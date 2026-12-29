//! Short notes in the chat about what this machine is doing, so that people can
//! see it is alive and looking for work even when there is none.
//!
//! They go to a channel of their own: the server keeps a limited history per
//! channel, and regular notes would push everything else out of a shared one.

use std::time::{Duration, Instant};

pub const CHANNEL: &str = "пульс";
/// A gap this short between two jobs is still the same run of work.
const GAP: Duration = Duration::from_secs(60);

pub fn default_every() -> u64 {
    30
}

/// What the agent sees on one look at the board.
pub struct Look<'a> {
    pub now: Instant,
    /// How many jobs run now.
    pub running: usize,
    /// Jobs taken since the agent started, and the title of the last one. A quick
    /// job may begin and end between two looks, so `running` alone would miss it.
    pub taken: (u32, &'a str),
    /// Jobs finished since the agent started: all right, with errors.
    pub finished: (u32, u32),
    pub paused: bool,
    /// The board was read, and there was nothing to take.
    pub nothing: bool,
}

pub struct Pulse {
    every: Duration,
    next: Instant,
    /// Since when it has been working or free.
    since: Instant,
    working: bool,
    /// When a job was last seen running.
    last_job: Instant,
    /// `finished` when this run of work began.
    before: (u32, u32),
    /// `finished` and the number of jobs taken, as of the previous look.
    seen: ((u32, u32), u32),
    /// Looks at the board that found nothing, since the last note.
    looks: u32,
}

impl Pulse {
    /// `every_min` 0: no notes at all.
    pub fn new(every_min: u64, now: Instant) -> Option<Pulse> {
        let every = Duration::from_secs(every_min.saturating_mul(60));
        (every_min > 0).then_some(Pulse {
            every,
            next: now + every,
            since: now,
            working: false,
            last_job: now,
            before: (0, 0),
            seen: ((0, 0), 0),
            looks: 0,
        })
    }

    /// The note to post now, if it is time for one.
    pub fn look(&mut self, look: &Look) -> Option<String> {
        self.looks += u32::from(look.nothing);
        let (finished, taken) = std::mem::replace(&mut self.seen, (look.finished, look.taken.0));
        if look.running > 0 || look.taken.0 != taken {
            self.last_job = look.now;
            if !self.working {
                self.working = true;
                self.before = finished;
                return self.note(look, true, format!("▶ взял работу: {}", look.taken.1));
            }
        } else if self.working && look.now.duration_since(self.last_job) >= GAP {
            let text = format!("■ работа закончилась, заняла {}: {}", time(self.last_job - self.since), self.results(look));
            self.working = false;
            return self.note(look, true, text);
        }
        if look.now < self.next {
            return None;
        }
        let time = time(look.now - self.since);
        let text = if self.working {
            format!("⏳ работаю {time}: сейчас заданий {}, {}", look.running, self.results(look))
        } else if look.paused {
            format!("⏸ на паузе, работу не беру. Свободен {time}")
        } else if self.looks == 0 {
            format!("⚠️ доску прочитать не удалось. Свободен {time}")
        } else {
            format!("💤 проверил доску, работы нет. Проверок с прошлой отметки: {}, свободен {time}", self.looks)
        };
        self.note(look, false, text)
    }

    fn note(&mut self, look: &Look, changed: bool, text: String) -> Option<String> {
        self.next = look.now + self.every;
        self.looks = 0;
        if changed {
            self.since = look.now;
        }
        Some(text)
    }

    fn results(&self, look: &Look) -> String {
        format!("сделано {}, с ошибками {}", look.finished.0 - self.before.0, look.finished.1 - self.before.1)
    }
}

fn time(d: Duration) -> String {
    let min = d.as_secs() / 60;
    match (min / 60, min % 60) {
        (0, 0) => "меньше минуты".to_string(),
        (0, m) => format!("{m} мин"),
        (h, m) => format!("{h} ч {m} мин"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notes_when_free_and_when_working() {
        let start = Instant::now();
        let at = |min: u64| start + Duration::from_secs(min * 60);
        let look = |min, running, taken, finished, nothing| Look {
            now: at(min), running, taken: (taken, "ролик"), finished, paused: false, nothing,
        };
        assert!(Pulse::new(0, start).is_none());
        let mut p = Pulse::new(30, start).unwrap();

        // Free: a note every half hour, and only then.
        assert_eq!(p.look(&look(10, 0, 0, (0, 0), true)), None);
        assert_eq!(
            p.look(&look(30, 0, 0, (0, 0), true)).unwrap(),
            "💤 проверил доску, работы нет. Проверок с прошлой отметки: 2, свободен 30 мин"
        );
        assert_eq!(p.look(&look(31, 0, 0, (0, 0), true)), None);
        // It never claims a check that did not happen.
        let mut lost = Pulse::new(30, start).unwrap();
        assert!(lost.look(&look(30, 0, 0, (0, 0), false)).unwrap().starts_with("⚠️"));

        // Work: at once when it starts, then every half hour.
        assert_eq!(p.look(&look(40, 1, 1, (0, 0), false)).unwrap(), "▶ взял работу: ролик");
        assert_eq!(p.look(&look(69, 1, 5, (3, 1), false)), None);
        assert_eq!(
            p.look(&look(70, 1, 5, (3, 1), false)).unwrap(),
            "⏳ работаю 30 мин: сейчас заданий 1, сделано 3, с ошибками 1"
        );
        // A short gap between jobs is not the end.
        let gap = Look { now: at(70) + Duration::from_secs(20), ..look(70, 0, 5, (4, 1), true) };
        assert_eq!(p.look(&gap), None);
        assert_eq!(p.look(&look(71, 1, 6, (4, 1), false)), None);
        assert_eq!(
            p.look(&look(105, 0, 6, (5, 1), true)).unwrap(),
            "■ работа закончилась, заняла 31 мин: сделано 5, с ошибками 1"
        );
        // The next run counts from zero.
        assert!(p.look(&look(110, 1, 7, (5, 1), false)).is_some());
        assert!(p.look(&look(140, 1, 8, (6, 1), false)).unwrap().ends_with("сделано 1, с ошибками 0"));
        assert!(p.look(&look(145, 0, 8, (7, 1), true)).unwrap().ends_with("сделано 2, с ошибками 0"));
        // A job over before anyone looked still counts.
        assert_eq!(p.look(&look(150, 0, 9, (7, 2), true)).unwrap(), "▶ взял работу: ролик");
        assert_eq!(
            p.look(&look(151, 0, 9, (7, 2), true)).unwrap(),
            "■ работа закончилась, заняла меньше минуты: сделано 0, с ошибками 1"
        );
    }
}
