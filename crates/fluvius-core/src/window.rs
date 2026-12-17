//! Windowing strategies for stream aggregation.

use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};

use crate::event::Event;

/// Window assignment strategy.
#[derive(Debug, Clone)]
pub enum WindowStrategy {
    /// Fixed-size non-overlapping windows.
    Tumbling { duration: SignedDuration },
    /// Count-based windows.
    Count { size: usize },
}

/// An open window.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Window {
    /// Window start time.
    #[serde(with = "crate::timestamp_text")]
    pub start: Timestamp,
    /// Window end time.
    #[serde(with = "crate::timestamp_text")]
    pub end: Timestamp,
    pub count: usize,
    /// Events the operators process once every earlier window has closed.
    pub waiting: Vec<Event>,
}

impl Window {
    pub fn new(start: Timestamp, end: Timestamp) -> Self {
        Self {
            start,
            end,
            count: 0,
            waiting: Vec::new(),
        }
    }
}

/// Manages window lifecycle — creation, assignment, expiration.
pub struct WindowManager {
    strategy: WindowStrategy,
    windows: Vec<Window>,
}

fn whole_millis(duration: SignedDuration) -> i64 {
    i64::try_from(duration.as_millis()).expect("window durations fit in i64 milliseconds")
}

fn by_start(mut windows: Vec<Window>) -> Vec<Window> {
    windows.sort_by_key(|window| window.start);
    windows
}

impl WindowManager {
    pub fn new(strategy: WindowStrategy) -> Self {
        Self {
            strategy,
            windows: Vec::new(),
        }
    }

    /// Count an event into its window, creating the window if needed, and return the
    /// index of that window.
    pub fn assign(&mut self, event_time: Timestamp) -> usize {
        let (open_index, start, end) = match &self.strategy {
            WindowStrategy::Tumbling { duration } => {
                let duration_ms = whole_millis(*duration);
                let start_ms = (event_time.as_millisecond() / duration_ms) * duration_ms;
                let start = Timestamp::from_millisecond(start_ms).unwrap();
                let open_index = self.windows.iter().position(|w| w.start == start);
                (open_index, start, start + *duration)
            }
            WindowStrategy::Count { size } => {
                let open_index = self.windows.iter().position(|w| w.count < *size);
                (open_index, event_time, event_time)
            }
        };

        let index = open_index.unwrap_or_else(|| {
            self.windows.push(Window::new(start, end));
            self.windows.len() - 1
        });
        self.windows[index].count += 1;
        index
    }

    pub fn earlier_windows_closed(&self, index: usize, watermark: &Timestamp) -> bool {
        match self.strategy {
            WindowStrategy::Tumbling { .. } => self.windows[index].start <= *watermark,
            WindowStrategy::Count { .. } => true,
        }
    }

    pub fn hold(&mut self, index: usize, event: Event) {
        self.windows[index].waiting.push(event);
    }

    pub fn release(&mut self, watermark: &Timestamp) -> Vec<Event> {
        self.windows
            .iter_mut()
            .filter(|window| window.start <= *watermark)
            .flat_map(|window| std::mem::take(&mut window.waiting))
            .collect()
    }

    /// Get expired windows, oldest first: time-based when `end` is at or before the
    /// watermark, count-based when the window is full.
    pub fn expire(&mut self, watermark: &Timestamp) -> Vec<Window> {
        let count_size = if let WindowStrategy::Count { size } = &self.strategy {
            Some(*size)
        } else {
            None
        };
        let (expired, active): (Vec<_>, Vec<_>) = match count_size {
            Some(size) => self.windows.drain(..).partition(|w| w.count >= size),
            None => self.windows.drain(..).partition(|w| w.end <= *watermark),
        };
        self.windows = active;
        by_start(expired)
    }

    pub fn close_all(&mut self) -> Vec<Window> {
        by_start(std::mem::take(&mut self.windows))
    }

    /// Get a reference to all current windows.
    pub fn windows(&self) -> &[Window] {
        &self.windows
    }

    /// The windows still open, so a checkpoint can carry the events they hold. The
    /// strategy is left out, it comes from the topology rather than the checkpoint.
    pub fn snapshot(&self) -> serde_json::Value {
        serde_json::json!(self.windows)
    }

    pub fn restore(&mut self, state: serde_json::Value) {
        if let Some(windows) = crate::operator::restored("windows", state) {
            self.windows = windows;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEN_SECOND_WINDOWS: WindowStrategy = WindowStrategy::Tumbling {
        duration: SignedDuration::from_secs(10),
    };

    fn second(second: i64) -> Timestamp {
        Timestamp::from_second(second).unwrap()
    }

    #[test]
    fn test_tumbling_window() {
        let mut mgr = WindowManager::new(TEN_SECOND_WINDOWS);

        let idx1 = mgr.assign(second(1000));
        let idx2 = mgr.assign(second(1003));
        let idx3 = mgr.assign(second(1011));

        // the first two share a window, the third is in the next one
        assert_eq!(idx1, idx2);
        assert_ne!(idx1, idx3);
        assert_eq!(mgr.windows().len(), 2);
        assert_eq!(mgr.windows()[0].count, 2);
        assert_eq!(mgr.windows()[1].count, 1);
    }

    #[test]
    fn test_count_window_expires_when_full() {
        let mut mgr = WindowManager::new(WindowStrategy::Count { size: 3 });
        for i in 0..3 {
            mgr.assign(second(1000 + i));
        }

        let expired = mgr.expire(&second(1000));
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].count, 3);
        assert_eq!(mgr.windows().len(), 0);
    }

    #[test]
    fn test_count_window() {
        let mut mgr = WindowManager::new(WindowStrategy::Count { size: 3 });
        for i in 0..7 {
            mgr.assign(second(1000 + i));
        }

        let counts: Vec<usize> = mgr.windows().iter().map(|w| w.count).collect();
        assert_eq!(counts, vec![3, 3, 1]);

        let expired = mgr.expire(&second(1000));
        assert_eq!(expired.len(), 2);
        assert_eq!(expired[0].count, 3);
        assert_eq!(expired[1].count, 3);
        assert_eq!(mgr.windows().len(), 1);
        assert_eq!(mgr.windows()[0].count, 1);
    }

    #[test]
    fn test_count_window_partial_does_not_expire() {
        let mut mgr = WindowManager::new(WindowStrategy::Count { size: 3 });
        mgr.assign(second(1000));
        mgr.assign(second(1001));

        let expired = mgr.expire(&(second(1000) + SignedDuration::from_hours(24)));
        assert!(expired.is_empty());
        assert_eq!(mgr.windows().len(), 1);
        assert_eq!(mgr.windows()[0].count, 2);
    }

    /// A restored manager holds the counts the open windows had reached, so a count
    /// window fills at the size it was already partway to.
    #[test]
    fn test_window_snapshot_carries_open_windows() {
        let mut mgr = WindowManager::new(WindowStrategy::Count { size: 3 });
        mgr.assign(second(1000));
        mgr.assign(second(1001));

        let mut resumed = WindowManager::new(WindowStrategy::Count { size: 3 });
        resumed.restore(mgr.snapshot());
        assert_eq!(resumed.windows().len(), 1);
        assert_eq!(resumed.windows()[0].count, 2);

        resumed.assign(second(1002));
        assert_eq!(resumed.expire(&second(1000)).len(), 1);
    }

    #[test]
    fn test_window_snapshot_carries_waiting_events() {
        let mut mgr = WindowManager::new(TEN_SECOND_WINDOWS);
        let index = mgr.assign(second(1011));
        assert!(!mgr.earlier_windows_closed(index, &second(1009)));
        mgr.hold(index, Event::new("a", 0.0, 0.0, second(1011)));

        let mut resumed = WindowManager::new(TEN_SECOND_WINDOWS);
        resumed.restore(mgr.snapshot());
        assert!(resumed.release(&second(1009)).is_empty());

        let released = resumed.release(&second(1010));
        assert_eq!(released.len(), 1);
        assert_eq!(released[0].entity_id, "a");
        assert!(resumed.release(&second(1010)).is_empty());
    }

    #[test]
    fn test_window_expiration() {
        let mut mgr = WindowManager::new(TEN_SECOND_WINDOWS);
        mgr.assign(second(1000));
        mgr.assign(second(1015));

        let expired = mgr.expire(&second(1012));

        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].count, 1);
        assert_eq!(mgr.windows().len(), 1);
    }
}
