//! Adaptive repair rate.
//!
//! The receiver of each direction measures how many FEC sources it lost and
//! reports that to the sender a few times a second. The sender then picks the
//! smallest number of repairs per batch that would recover the measured
//! random loss, instead of always spending the fixed default.
//!
//! Loss is split by run length. Losing a few sources in a row is typical of
//! random path loss, which repairs can recover. Losing longer runs at once is
//! typical of a queue overflowing: more repairs would add load to the queue
//! that is already dropping packets, and a short coding window cannot recover
//! long runs anyway. Only the short runs therefore size the repair rate. The
//! long runs are still reported, so they can be observed.

use crate::foundation::time::{Duration, Instant};

use super::send::BATCH_SIZE;

/// Repairs per batch when no feedback is available: the fixed rate of
/// the original FEC, one repair for every five sources.
pub(super) const DEFAULT_REPAIRS: usize = 2;
/// At most this many repairs per batch, i.e. 60% of the sources.
pub(super) const MAX_REPAIRS: usize = 6;
/// The receiver reports at most this often while it receives sources.
pub(crate) const REPORT_INTERVAL: Duration = Duration::from_millis(200);
/// Without a report for this long, the sender goes back to the default rate.
const FEEDBACK_TIMEOUT: Duration = Duration::from_secs(2);
/// A run of up to this many lost sources counts as random loss.
pub(super) const RANDOM_RUN_LIMIT: u64 = 3;
/// The chance that a batch loses more sources than its repairs can recover.
const TARGET_FAILURE: f64 = 1e-3;
/// The rate goes down one step only after this many reports in a row asked
/// for less, so a short quiet spell does not drop protection.
const DECREASE_AFTER: u32 = 5;
/// How much of the history a report keeps; lower adapts faster. Loss going up
/// is followed faster than loss going down.
const DECAY_RISING: f64 = 0.5;
const DECAY_FALLING: f64 = 0.8;

/// What a receiver observed since its previous report.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Report {
    /// Sources the sender sent, judged from the source IDs.
    pub expected: u32,
    /// Sources that arrived themselves.
    pub received: u32,
    /// Sources rebuilt from repairs.
    pub recovered: u32,
    /// Sources lost in runs of at most [`RANDOM_RUN_LIMIT`].
    pub random_lost: u32,
    /// Sources lost in longer runs.
    pub burst_lost: u32,
}

/// Timing of a report, for the sender's rate control. Sent after the loss
/// counts; a report without it is still a valid loss report.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Timing {
    /// The highest source ID received so far.
    pub highest: u64,
    /// How long ago that source arrived, so the sender can take the time it
    /// waited for this report out of its round-trip sample.
    pub hold_us: u32,
    /// Bytes of all frames received on the connection during the interval.
    pub received_bytes: u32,
    /// The length of that interval.
    pub interval_us: u32,
}

fn micros(duration: Duration) -> u32 {
    u32::try_from(duration.as_micros()).unwrap_or(u32::MAX)
}

fn add(counter: &mut u32, value: u64) {
    *counter = counter.saturating_add(u32::try_from(value).unwrap_or(u32::MAX));
}

/// Counts arriving source IDs on the receive side.
#[derive(Default)]
pub(crate) struct LossMeter {
    highest: Option<u64>,
    /// When the highest source arrived.
    highest_at: Option<Instant>,
    report: Report,
    /// When the first source of the pending report arrived.
    started: Option<Instant>,
    /// When the previous report was taken, and the byte count then.
    last_report: Option<(Instant, u64)>,
}

impl LossMeter {
    /// A source delivered for the first time, as it arrived (not recovered).
    pub fn on_source(&mut self, id: u64, now: Instant) {
        self.started.get_or_insert(now);
        match self.highest {
            Some(highest) if id <= highest => {
                // A reordered source that an earlier gap counted as lost.
                // Gaps that reordering creates are short, so take it back
                // from the random loss first.
                add(&mut self.report.received, 1);
                if self.report.random_lost > 0 {
                    self.report.random_lost -= 1;
                } else {
                    self.report.burst_lost = self.report.burst_lost.saturating_sub(1);
                }
            }
            highest => {
                let gap = highest.map_or(0, |highest| id - highest - 1);
                if gap <= RANDOM_RUN_LIMIT {
                    add(&mut self.report.random_lost, gap);
                } else {
                    add(&mut self.report.burst_lost, gap);
                }
                add(&mut self.report.expected, gap + 1);
                add(&mut self.report.received, 1);
                self.highest = Some(id);
                self.highest_at = Some(now);
            }
        }
    }

    pub fn on_recovered(&mut self) {
        add(&mut self.report.recovered, 1);
    }

    /// When the pending report is due, if any source arrived since the last.
    pub fn deadline(&self) -> Option<Instant> {
        self.started.map(|started| started + REPORT_INTERVAL)
    }

    /// `received_bytes` counts every byte received on the connection so far.
    pub fn take_report(&mut self, now: Instant, received_bytes: u64) -> Option<(Report, Timing)> {
        let started = self.started?;
        if started + REPORT_INTERVAL > now {
            return None;
        }
        self.started = None;
        // Measure from the previous report when traffic continued since; after
        // a pause, from the first source of this interval.
        let (since, bytes_before) = match self.last_report {
            Some((at, bytes)) if started.saturating_duration_since(at) < REPORT_INTERVAL => {
                (at, bytes)
            }
            _ => (started, received_bytes),
        };
        self.last_report = Some((now, received_bytes));
        let timing = Timing {
            highest: self.highest.unwrap_or_default(),
            hold_us: self
                .highest_at
                .map_or(0, |at| micros(now.saturating_duration_since(at))),
            received_bytes: u32::try_from(received_bytes - bytes_before).unwrap_or(u32::MAX),
            interval_us: micros(now.saturating_duration_since(since)),
        };
        Some((std::mem::take(&mut self.report), timing))
    }
}

/// The chance that more than `repairs` of `BATCH_SIZE + repairs` packets are
/// lost when each is lost independently with probability `loss`.
fn failure_probability(repairs: usize, loss: f64) -> f64 {
    let n = (BATCH_SIZE + repairs) as i32;
    let mut coefficient = 1.0;
    let mut recoverable = 0.0;
    for lost in 0..=repairs as i32 {
        if lost > 0 {
            coefficient *= f64::from(n - lost + 1) / f64::from(lost);
        }
        recoverable += coefficient * loss.powi(lost) * (1.0 - loss).powi(n - lost);
    }
    (1.0 - recoverable).max(0.0)
}

/// The fewest repairs per batch that keep the chance of an unrecoverable
/// batch at or under the target for random loss at rate `loss`.
pub(super) fn required_repairs(loss: f64) -> usize {
    if loss <= 0.0 {
        return 0;
    }
    (0..=MAX_REPAIRS)
        .find(|&repairs| failure_probability(repairs, loss) <= TARGET_FAILURE)
        .unwrap_or(MAX_REPAIRS)
}

/// Picks the repair rate on the send side from the peer's reports.
pub(super) struct Controller {
    repairs: usize,
    expected: f64,
    random_lost: f64,
    burst_lost: f64,
    lower_streak: u32,
    last_report: Option<Instant>,
    last_sequence: Option<u64>,
    reports: u64,
}

impl Default for Controller {
    fn default() -> Self {
        Self {
            repairs: DEFAULT_REPAIRS,
            expected: 0.0,
            random_lost: 0.0,
            burst_lost: 0.0,
            lower_streak: 0,
            last_report: None,
            last_sequence: None,
            reports: 0,
        }
    }
}

impl Controller {
    pub fn on_report(&mut self, sequence: u64, report: &Report, now: Instant) {
        // Ignore a report that arrived after a newer one.
        if self.last_sequence.is_some_and(|last| sequence <= last) {
            return;
        }
        self.last_sequence = Some(sequence);
        self.last_report = Some(now);
        self.reports += 1;
        if report.expected == 0 {
            return;
        }
        let expected = f64::from(report.expected);
        let random_lost = f64::from(report.random_lost).min(expected);
        let burst_lost = f64::from(report.burst_lost).min(expected);
        let decay = if random_lost / expected > self.random_loss() {
            DECAY_RISING
        } else {
            DECAY_FALLING
        };
        self.expected = self.expected * decay + expected;
        self.random_lost = self.random_lost * decay + random_lost;
        self.burst_lost = self.burst_lost * decay + burst_lost;

        let needed = required_repairs(self.random_loss());
        if needed >= self.repairs {
            self.repairs = needed;
            self.lower_streak = 0;
        } else {
            self.lower_streak += 1;
            if self.lower_streak >= DECREASE_AFTER {
                self.repairs -= 1;
                self.lower_streak = 0;
            }
        }
    }

    /// Repairs per batch to send now.
    pub fn repairs(&mut self, now: Instant) -> usize {
        if self
            .last_report
            .is_some_and(|at| now.saturating_duration_since(at) > FEEDBACK_TIMEOUT)
        {
            // Stale estimate: the peer stopped reporting, or the traffic
            // stopped. Start over from the default when it resumes.
            *self = Self {
                last_sequence: self.last_sequence,
                reports: self.reports,
                ..Self::default()
            };
        }
        self.repairs
    }

    pub fn random_loss(&self) -> f64 {
        if self.expected > 0.0 {
            self.random_lost / self.expected
        } else {
            0.0
        }
    }

    pub fn burst_loss(&self) -> f64 {
        if self.expected > 0.0 {
            self.burst_lost / self.expected
        } else {
            0.0
        }
    }

    pub fn reports(&self) -> u64 {
        self.reports
    }

    /// The current rate, without checking whether it went stale.
    pub fn current(&self) -> usize {
        self.repairs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repair_count_follows_random_loss() {
        assert_eq!(required_repairs(0.0), 0);
        assert_eq!(required_repairs(0.00005), 0);
        assert_eq!(required_repairs(0.001), 1);
        assert_eq!(required_repairs(0.003), 1);
        // Around 1% the original fixed rate is what the target needs.
        assert_eq!(required_repairs(0.01), DEFAULT_REPAIRS);
        assert_eq!(required_repairs(0.05), 4);
        assert_eq!(required_repairs(0.5), MAX_REPAIRS);
        for loss in [0.001, 0.01, 0.03, 0.1] {
            let repairs = required_repairs(loss);
            assert!(failure_probability(repairs, loss) <= TARGET_FAILURE || repairs == MAX_REPAIRS);
            if repairs > 0 {
                assert!(failure_probability(repairs - 1, loss) > TARGET_FAILURE);
            }
        }
    }

    #[test]
    fn meter_splits_short_and_long_runs() {
        let now = Instant::now();
        let mut meter = LossMeter::default();
        assert_eq!(meter.take_report(now, 0), None);
        for id in [0, 1, 3, 4, 8, 9, 20] {
            meter.on_source(id, now);
        }
        meter.on_recovered();
        assert_eq!(meter.take_report(now, 0), None);
        let (report, _) = meter.take_report(now + REPORT_INTERVAL, 0).unwrap();
        assert_eq!(
            report,
            Report {
                expected: 21,
                received: 7,
                recovered: 1,
                // 2, then 5..=7
                random_lost: 4,
                // 10..=19
                burst_lost: 10,
            }
        );
        // The next report starts empty but keeps the position.
        assert_eq!(meter.deadline(), None);
        meter.on_source(21, now + REPORT_INTERVAL);
        let (report, _) = meter.take_report(now + REPORT_INTERVAL * 2, 0).unwrap();
        assert_eq!((report.expected, report.received), (1, 1));
    }

    #[test]
    fn meter_reports_timing_for_rate_control() {
        let now = Instant::now();
        let ms = Duration::from_millis;
        let mut meter = LossMeter::default();
        meter.on_source(0, now);
        meter.on_source(5, now + ms(150));
        let (_, timing) = meter.take_report(now + ms(200), 10_000).unwrap();
        // The first interval starts with the first source.
        assert_eq!(
            timing,
            Timing {
                highest: 5,
                hold_us: 50_000,
                received_bytes: 0,
                interval_us: 200_000,
            }
        );
        // Continuous traffic: the next interval starts at the previous
        // report and counts the bytes since then.
        meter.on_source(6, now + ms(250));
        let (_, timing) = meter.take_report(now + ms(450), 60_000).unwrap();
        assert_eq!(
            (timing.highest, timing.received_bytes, timing.interval_us),
            (6, 50_000, 250_000)
        );
        // After a pause the idle time is not counted.
        meter.on_source(7, now + ms(2000));
        let (_, timing) = meter.take_report(now + ms(2200), 61_000).unwrap();
        assert_eq!((timing.received_bytes, timing.interval_us), (0, 200_000));
    }

    #[test]
    fn meter_takes_back_reordered_sources() {
        let now = Instant::now();
        let mut meter = LossMeter::default();
        meter.on_source(0, now);
        meter.on_source(2, now);
        meter.on_source(1, now);
        let (report, _) = meter.take_report(now + REPORT_INTERVAL, 0).unwrap();
        assert_eq!(report.expected, 3);
        assert_eq!(report.received, 3);
        assert_eq!(report.random_lost, 0);
    }

    fn report(expected: u32, random_lost: u32, burst_lost: u32) -> Report {
        Report {
            expected,
            received: expected - random_lost - burst_lost,
            random_lost,
            burst_lost,
            recovered: 0,
        }
    }

    #[test]
    fn controller_starts_at_default_and_drops_repairs_on_a_clean_path() {
        let now = Instant::now();
        let mut controller = Controller::default();
        assert_eq!(controller.repairs(now), DEFAULT_REPAIRS);
        let mut steps = Vec::new();
        for sequence in 0..20 {
            controller.on_report(sequence, &report(500, 0, 0), now);
            steps.push(controller.repairs(now));
        }
        // One step down after every DECREASE_AFTER clean reports.
        assert_eq!(steps[DECREASE_AFTER as usize - 2], DEFAULT_REPAIRS);
        assert_eq!(steps[DECREASE_AFTER as usize - 1], DEFAULT_REPAIRS - 1);
        assert_eq!(*steps.last().unwrap(), 0);
    }

    #[test]
    fn controller_raises_repairs_at_once_when_loss_appears() {
        let now = Instant::now();
        let mut controller = Controller::default();
        for sequence in 0..20 {
            controller.on_report(sequence, &report(500, 0, 0), now);
        }
        assert_eq!(controller.repairs(now), 0);
        // One report with 10% random loss, against a second of clean history.
        controller.on_report(20, &report(500, 50, 0), now);
        assert!(controller.repairs(now) >= 3);
    }

    #[test]
    fn long_runs_do_not_raise_repairs() {
        let now = Instant::now();
        let mut controller = Controller::default();
        for sequence in 0..20 {
            // 20% lost, all in long runs: a queue overflowing.
            controller.on_report(sequence, &report(500, 0, 100), now);
        }
        assert_eq!(controller.repairs(now), 0);
        assert!((controller.burst_loss() - 0.2).abs() < 1e-9);
    }

    #[test]
    fn stale_and_reordered_reports_are_handled() {
        let now = Instant::now();
        let mut controller = Controller::default();
        controller.on_report(5, &report(500, 50, 0), now);
        let raised = controller.repairs(now);
        assert!(raised > DEFAULT_REPAIRS);
        // An older report arriving late changes nothing.
        controller.on_report(4, &report(500, 0, 0), now);
        assert_eq!(controller.reports(), 1);
        // Without reports the sender goes back to the default.
        assert_eq!(
            controller.repairs(now + FEEDBACK_TIMEOUT + Duration::from_millis(1)),
            DEFAULT_REPAIRS
        );
        assert_eq!(controller.random_loss(), 0.0);
        // Sequence numbers keep counting after the reset.
        controller.on_report(5, &report(500, 50, 0), now);
        assert_eq!(controller.reports(), 1);
    }
}
