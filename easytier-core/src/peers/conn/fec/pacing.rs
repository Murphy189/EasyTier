//! Rate control and pacing.
//!
//! The receiver's reports say how many bytes arrived over how long, and which
//! source arrived last. From that the sender estimates the rate the path
//! delivers and the round-trip time, and spaces its packets at about that
//! rate instead of sending them in bursts. A traffic policer or a shallow
//! queue then sees a steady flow below its limit, and the excess waits or is
//! dropped in this end's send queue, where the inner traffic's own congestion
//! control sees it, instead of being dropped in a burst along the path.
//!
//! The estimate follows the delivery rate rather than the loss rate, because
//! a policer passes exactly its rate whatever is sent to it, while random
//! loss says nothing about the available rate. The controller periodically
//! sends a little faster to find out whether more is available, and slower to
//! drain any queue that probing built. Loss only counts as a limit when the
//! delivery rate stopped growing as well: while starting, when the rate
//! stays flat, and while probing, when the loss rises above the loss of
//! ordinary sending and the extra rate did not arrive. Delay counts only
//! when the round-trip time grows while this end is sending at its rate.

use std::collections::VecDeque;

use crate::foundation::time::{Duration, Instant};

use super::adaptive::{Report, Timing};

/// The lowest pacing rate, in bytes per second (256 kbit/s).
pub(crate) const MIN_RATE: f64 = 32_000.0;
/// Delivery-rate samples kept for the estimate: about two seconds of reports.
const BANDWIDTH_SAMPLES: usize = 10;
/// Samples older than this no longer count, even if nothing replaced them.
const SAMPLE_LIFETIME: Duration = Duration::from_secs(10);
/// The shortest interval whose byte count is a usable rate sample.
const MIN_SAMPLE_INTERVAL: Duration = Duration::from_millis(50);
/// How long the lowest round-trip time stays the baseline.
const MIN_RTT_LIFETIME: Duration = Duration::from_secs(10);
/// Without a report for this long, pacing stops until reports resume.
const FEEDBACK_TIMEOUT: Duration = Duration::from_secs(2);
/// Rate gains: while searching for the rate at the start, after a limit to
/// drain the queue it built, and the steady cycle of one report probing
/// above the estimate, one draining below it, and six at it.
const STARTUP_GAIN: f64 = 2.0;
const DRAIN_GAIN: f64 = 0.75;
const CYCLE: [f64; 8] = [1.25, 0.75, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0];
/// The start ends when the estimate grew by less than this for three reports
/// in which this end sent at its rate: when it sent less, the inner traffic
/// had not caught up yet, which says nothing about the path.
const STARTUP_GROWTH: f64 = 1.25;
const STARTUP_FLAT_REPORTS: u32 = 3;
/// Loss above this while starting, with the delivery rate no longer
/// growing, means the start overshot.
const STARTUP_LOSS: f64 = 0.05;
/// Probing hit a limit when its loss exceeds ordinary loss by this much.
const PROBE_LOSS_MARGIN: f64 = 0.02;
/// A probe whose delivery exceeds the estimate by this much starts a new
/// search: the estimate was limited by demand, not by the path.
const PROBE_GROWTH: f64 = 1.1;
/// A probe that delivered at least this much more than the estimate got its
/// extra rate through, whatever its loss.
const PROBE_DELIVERED: f64 = PROBE_GROWTH;
/// Queueing delay that counts as a standing queue: a quarter of the lowest
/// round-trip time, and at least this much.
const MIN_QUEUE_DELAY: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
    Startup { best: f64, flat: u32 },
    Drain,
    Cruise { phase: usize },
}

/// Estimates the path's rate from the peer's reports.
pub(crate) struct RateController {
    mode: Mode,
    samples: VecDeque<(Instant, f64)>,
    min_rtt: Option<(Duration, Instant)>,
    rtt: Option<Duration>,
    /// Loss while not probing, as a baseline for probes.
    cruise_loss: Option<f64>,
    high_delay_reports: u32,
    /// The writer held packets back for the pacer since the last report, so
    /// the report reflects the paced rate, not the demand.
    limited: bool,
    last_report: Option<Instant>,
    last_sequence: Option<u64>,
    congestion_events: u64,
}

impl Default for RateController {
    fn default() -> Self {
        Self {
            mode: Mode::Startup { best: 0.0, flat: 0 },
            samples: VecDeque::new(),
            min_rtt: None,
            rtt: None,
            cruise_loss: None,
            high_delay_reports: 0,
            limited: false,
            last_report: None,
            last_sequence: None,
            congestion_events: 0,
        }
    }
}

impl RateController {
    /// `sent_at` is when the report's highest source was sent, if known.
    pub fn on_report(
        &mut self,
        sequence: u64,
        report: &Report,
        timing: &Timing,
        sent_at: Option<Instant>,
        now: Instant,
    ) {
        if self.last_sequence.is_some_and(|last| sequence <= last) {
            return;
        }
        self.expire(now);
        self.last_sequence = Some(sequence);
        self.last_report = Some(now);
        let limited = std::mem::take(&mut self.limited);

        if let Some(sent_at) = sent_at {
            let rtt = now
                .saturating_duration_since(sent_at)
                .saturating_sub(Duration::from_micros(timing.hold_us.into()));
            if self.min_rtt.is_none_or(|(min, at)| {
                rtt <= min || now.saturating_duration_since(at) > MIN_RTT_LIFETIME
            }) {
                self.min_rtt = Some((rtt, now));
            }
            self.rtt = Some(self.rtt.map_or(rtt, |smoothed| (smoothed * 7 + rtt) / 8));
        }

        let loss = if report.expected > 0 {
            f64::from(report.random_lost.saturating_add(report.burst_lost))
                / f64::from(report.expected)
        } else {
            0.0
        };
        let interval = Duration::from_micros(timing.interval_us.into());
        let sample = (interval >= MIN_SAMPLE_INTERVAL && timing.received_bytes > 0)
            .then(|| f64::from(timing.received_bytes) / interval.as_secs_f64());
        let before = self.bandwidth();
        if let Some(sample) = sample
            // A low sample only says the path is slower when this end was
            // sending at its rate; otherwise there was simply less to send.
            && (limited || before.is_none_or(|bandwidth| sample >= bandwidth))
        {
            self.samples.push_back((now, sample));
            while self.samples.len() > BANDWIDTH_SAMPLES {
                self.samples.pop_front();
            }
        }

        let queueing = limited
            && match (self.rtt, self.min_rtt) {
                (Some(rtt), Some((min, _))) => rtt > min + (min / 4).max(MIN_QUEUE_DELAY),
                _ => false,
            };
        self.high_delay_reports = if queueing {
            self.high_delay_reports + 1
        } else {
            0
        };

        match self.mode {
            Mode::Startup { best, flat } => {
                let bandwidth = self.bandwidth().unwrap_or(0.0);
                let growing = bandwidth >= best * STARTUP_GROWTH;
                let (best, flat) = if growing {
                    (bandwidth, 0)
                } else if limited {
                    (best, flat + 1)
                } else {
                    (best, flat)
                };
                // Random loss does not stop the delivery rate from growing;
                // a policer does.
                let overshoot =
                    limited && !growing && loss > STARTUP_LOSS || self.high_delay_reports >= 2;
                if overshoot {
                    self.congestion(sample);
                }
                self.mode = if overshoot || flat >= STARTUP_FLAT_REPORTS {
                    Mode::Drain
                } else {
                    Mode::Startup { best, flat }
                };
            }
            Mode::Drain => self.mode = Mode::Cruise { phase: 2 },
            Mode::Cruise { phase } => {
                if CYCLE[phase] > 1.0 {
                    let ordinary = self.cruise_loss.unwrap_or(0.0);
                    let delivered = match (sample, before) {
                        (Some(sample), Some(before)) => sample >= before * PROBE_DELIVERED,
                        _ => false,
                    };
                    if limited
                        && !delivered
                        && loss > ordinary + PROBE_LOSS_MARGIN.max(ordinary / 2.0)
                    {
                        // The extra rate did not get through.
                        self.congestion(sample);
                    } else if limited
                        && let (Some(sample), Some(before)) = (sample, before)
                        && sample >= before * PROBE_GROWTH
                    {
                        self.mode = Mode::Startup {
                            best: sample,
                            flat: 0,
                        };
                        return;
                    }
                } else {
                    self.cruise_loss = Some(
                        self.cruise_loss
                            .map_or(loss, |ordinary| ordinary * 0.8 + loss * 0.2),
                    );
                    if self.high_delay_reports >= 2 {
                        self.congestion(sample);
                        self.high_delay_reports = 0;
                        self.mode = Mode::Drain;
                        return;
                    }
                }
                self.mode = Mode::Cruise {
                    phase: (phase + 1) % CYCLE.len(),
                };
            }
        }
    }

    /// The estimate overshot: what the path delivered now replaces it.
    fn congestion(&mut self, sample: Option<f64>) {
        self.congestion_events += 1;
        if let Some(sample) = sample {
            self.samples.clear();
            self.samples.push_back((
                self.last_report.unwrap_or_else(Instant::now),
                sample.max(MIN_RATE),
            ));
        }
    }

    /// Forgets everything once reports stopped, keeping only the counters.
    fn expire(&mut self, now: Instant) {
        if self
            .last_report
            .is_some_and(|at| now.saturating_duration_since(at) > FEEDBACK_TIMEOUT)
        {
            *self = Self {
                last_sequence: self.last_sequence,
                congestion_events: self.congestion_events,
                ..Self::default()
            };
        }
        while self
            .samples
            .front()
            .is_some_and(|(at, _)| now.saturating_duration_since(*at) > SAMPLE_LIFETIME)
        {
            self.samples.pop_front();
        }
    }

    /// The writer held a packet back to keep to the rate.
    pub fn set_limited(&mut self) {
        self.limited = true;
    }

    fn gain(&self) -> f64 {
        match self.mode {
            Mode::Startup { .. } => STARTUP_GAIN,
            Mode::Drain => DRAIN_GAIN,
            Mode::Cruise { phase } => CYCLE[phase],
        }
    }

    /// The delivery rate the path supports, in bytes per second.
    pub fn bandwidth(&self) -> Option<f64> {
        self.samples
            .iter()
            .map(|(_, sample)| *sample)
            .max_by(f64::total_cmp)
    }

    /// The rate to pace at now, in bytes per second; none without an estimate.
    pub fn pacing_rate(&mut self, now: Instant) -> Option<f64> {
        self.expire(now);
        self.last_report?;
        self.bandwidth()
            .map(|bandwidth| (bandwidth * self.gain()).max(MIN_RATE))
    }

    pub fn min_rtt(&self) -> Option<Duration> {
        self.min_rtt.map(|(min, _)| min)
    }

    pub fn rtt(&self) -> Option<Duration> {
        self.rtt
    }

    pub fn congestion_events(&self) -> u64 {
        self.congestion_events
    }
}

/// When recent sources were sent, to time the reports that name them.
#[derive(Default)]
pub(crate) struct SendHistory {
    sent: VecDeque<(u64, Instant)>,
}

const HISTORY_LIMIT: usize = 8192;
const HISTORY_LIFETIME: Duration = Duration::from_secs(5);

impl SendHistory {
    pub fn record(&mut self, id: u64, now: Instant) {
        self.sent.push_back((id, now));
        while self.sent.len() > HISTORY_LIMIT
            || self
                .sent
                .front()
                .is_some_and(|(_, at)| now.saturating_duration_since(*at) > HISTORY_LIFETIME)
        {
            self.sent.pop_front();
        }
    }

    pub fn sent_at(&self, id: u64) -> Option<Instant> {
        // IDs are recorded in increasing order.
        let index = self.sent.binary_search_by_key(&id, |(id, _)| *id).ok()?;
        Some(self.sent[index].1)
    }
}

/// Spaces packets at a rate. It lets a little time accumulate as credit, so
/// a timer that wakes late does not cost throughput, but not enough for a
/// long burst after an idle period.
#[derive(Default)]
pub(super) struct Pacer {
    next: Option<Instant>,
    lateness: Duration,
}

const MIN_CREDIT: Duration = Duration::from_millis(2);
const MAX_CREDIT: Duration = Duration::from_millis(20);
/// Credit always covers at least this many bytes, about two full packets.
const MIN_CREDIT_BYTES: f64 = 3000.0;

impl Pacer {
    /// When the next packet may go, if not now.
    pub fn wait_until(&self, now: Instant) -> Option<Instant> {
        self.next.filter(|next| *next > now)
    }

    /// Accounts for a packet sent now; `None` means sending is not paced.
    pub fn sent(&mut self, bytes: usize, rate: Option<f64>, now: Instant) {
        let Some(rate) = rate else {
            self.next = None;
            return;
        };
        let credit = (self.lateness * 2)
            .clamp(MIN_CREDIT, MAX_CREDIT)
            .max(Duration::from_secs_f64(MIN_CREDIT_BYTES / rate));
        let earliest = now.checked_sub(credit).unwrap_or(now);
        let start = self.next.map_or(earliest, |next| next.max(earliest));
        self.next = Some(start + Duration::from_secs_f64(bytes as f64 / rate));
    }

    /// The writer slept until `target` and woke at `now`.
    pub fn woke(&mut self, target: Instant, now: Instant) {
        let late = now.saturating_duration_since(target);
        self.lateness = (self.lateness * 7 + late) / 8;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn report(expected: u32, lost: u32) -> Report {
        Report {
            expected,
            received: expected - lost,
            random_lost: lost,
            ..Default::default()
        }
    }

    fn timing(bytes_per_second: f64) -> Timing {
        Timing {
            highest: 0,
            hold_us: 0,
            received_bytes: (bytes_per_second / 5.0) as u32,
            interval_us: 200_000,
        }
    }

    /// Feeds reports 200 ms apart; `delivered` maps the pacing rate the
    /// sender used to the rate that arrived and the loss of that report.
    fn run(
        controller: &mut RateController,
        start: Instant,
        reports: std::ops::Range<u64>,
        delivered: impl Fn(Option<f64>) -> (f64, u32),
    ) -> Instant {
        let mut now = start;
        for sequence in reports {
            let rate = controller.pacing_rate(now);
            let (rate, lost) = delivered(rate);
            controller.set_limited();
            now += MS * 200;
            controller.on_report(sequence, &report(1000, lost), &timing(rate), None, now);
        }
        now
    }

    #[test]
    fn unpaced_until_a_rate_sample_arrives() {
        let now = Instant::now();
        let mut controller = RateController::default();
        assert_eq!(controller.pacing_rate(now), None);
        // The first interval after a pause has no byte count.
        controller.on_report(0, &report(10, 0), &Timing::default(), None, now);
        assert_eq!(controller.pacing_rate(now), None);
        controller.on_report(1, &report(10, 0), &timing(1e6), None, now);
        assert_eq!(controller.pacing_rate(now), Some(2e6));
        // An older report changes nothing.
        controller.on_report(1, &report(10, 0), &timing(9e6), None, now);
        assert_eq!(controller.bandwidth(), Some(1e6));
    }

    #[test]
    fn finds_a_policed_rate_and_keeps_to_it() {
        // A 5 MB/s policer: the path delivers at most that much, and drops
        // whatever is sent above it.
        let limit = 5e6;
        let policer = |rate: Option<f64>| {
            let sent = rate.unwrap_or(1e9).min(4.0 * limit);
            let lost = ((sent - limit).max(0.0) / sent * 1000.0) as u32;
            (sent.min(limit), lost)
        };
        let now = Instant::now();
        let mut controller = RateController::default();
        controller.on_report(0, &report(1000, 0), &timing(1e5), None, now);
        let now = run(&mut controller, now, 1..60, policer);
        let bandwidth = controller.bandwidth().unwrap();
        assert!(
            (limit * 0.95..=limit * 1.05).contains(&bandwidth),
            "{bandwidth}"
        );
        // Over a whole cycle, the average rate is close to the limit.
        let mut sum = 0.0;
        let mut now = now;
        for sequence in 60..60 + CYCLE.len() as u64 {
            let rate = controller.pacing_rate(now).unwrap();
            sum += rate;
            let (delivered, lost) = policer(Some(rate));
            controller.set_limited();
            now += MS * 200;
            controller.on_report(sequence, &report(1000, lost), &timing(delivered), None, now);
        }
        let average = sum / CYCLE.len() as f64;
        assert!((limit * 0.95..=limit * 1.1).contains(&average), "{average}");
    }

    #[test]
    fn random_loss_does_not_lower_the_rate() {
        // A 10 MB/s path that loses 5% of everything at any rate.
        let path = |rate: Option<f64>| {
            let sent = rate.unwrap_or(1e9).min(10e6);
            (sent * 0.95, 50)
        };
        let now = Instant::now();
        let mut controller = RateController::default();
        controller.on_report(0, &report(1000, 50), &timing(1e5), None, now);
        run(&mut controller, now, 1..80, path);
        let bandwidth = controller.bandwidth().unwrap();
        assert!(bandwidth >= 9e6, "{bandwidth}");
    }

    #[test]
    fn heavy_random_loss_does_not_stop_the_start() {
        // A 10 MB/s path that loses 8% of everything at any rate, with loss
        // that varies from report to report around that.
        let lost = std::cell::Cell::new(0u32);
        let path = |rate: Option<f64>| {
            let sent = rate.unwrap_or(1e9).min(10e6);
            lost.set((lost.get() + 37) % 120);
            (sent * 0.92, 20 + lost.get())
        };
        let now = Instant::now();
        let mut controller = RateController::default();
        controller.on_report(0, &report(1000, 80), &timing(1e5), None, now);
        run(&mut controller, now, 1..80, path);
        let bandwidth = controller.bandwidth().unwrap();
        assert!(bandwidth >= 8.5e6, "{bandwidth}");
    }

    #[test]
    fn slowly_growing_demand_reaches_the_path_rate() {
        // A 10 MB/s path and an inner flow whose demand grows by a third each
        // report, as a TCP flow ramping up behind a long round trip.
        let now = Instant::now();
        let mut now_at = now;
        let mut controller = RateController::default();
        controller.on_report(0, &report(1000, 10), &timing(1e5), None, now);
        let mut demand: f64 = 1e5;
        for sequence in 1..120 {
            let rate = controller.pacing_rate(now_at).unwrap_or(f64::MAX);
            if rate < demand {
                controller.set_limited();
            }
            let delivered = demand.min(rate).min(10e6) * 0.99;
            demand = (demand * 1.33).min(20e6);
            now_at += MS * 200;
            controller.on_report(
                sequence,
                &report(1000, 10),
                &timing(delivered),
                None,
                now_at,
            );
        }
        let bandwidth = controller.bandwidth().unwrap();
        assert!(bandwidth >= 9e6, "{bandwidth}");
    }

    #[test]
    fn demand_below_the_estimate_keeps_it() {
        let now = Instant::now();
        let mut controller = RateController::default();
        controller.on_report(0, &report(1000, 0), &timing(8e6), None, now);
        // Little to send: low samples without the pacer holding anything back.
        for sequence in 1..20 {
            controller.on_report(sequence, &report(10, 0), &timing(1e4), None, now);
        }
        assert_eq!(controller.bandwidth(), Some(8e6));
        // The same samples while the pacer held packets back do count.
        for sequence in 20..20 + BANDWIDTH_SAMPLES as u64 {
            controller.set_limited();
            controller.on_report(sequence, &report(10, 0), &timing(1e6), None, now);
        }
        assert_eq!(controller.bandwidth(), Some(1e6));
    }

    #[test]
    fn growing_delay_drains_the_queue() {
        let start = Instant::now();
        let mut controller = RateController::default();
        let mut now = start;
        let mut sequence = 0;
        let mut send = |controller: &mut RateController, rtt: Duration, rate: f64| {
            let sent_at = now;
            now += rtt;
            controller.set_limited();
            controller.on_report(
                sequence,
                &report(1000, 0),
                &timing(rate),
                Some(sent_at),
                now,
            );
            sequence += 1;
            now += MS * 200 - rtt;
        };
        for _ in 0..20 {
            send(&mut controller, MS * 40, 4e6);
        }
        assert_eq!(controller.min_rtt(), Some(MS * 40));
        let events = controller.congestion_events();
        // A queue builds: the round trip grows while sending at the rate.
        for _ in 0..8 {
            send(&mut controller, MS * 120, 3e6);
        }
        assert!(controller.congestion_events() > events);
        assert!(controller.rtt().unwrap() > MS * 60);
        assert!(controller.bandwidth().unwrap() <= 3e6);
    }

    #[test]
    fn round_trip_excludes_the_time_the_report_waited() {
        let now = Instant::now();
        let mut controller = RateController::default();
        let timing = Timing {
            hold_us: 150_000,
            ..timing(1e6)
        };
        controller.on_report(0, &report(10, 0), &timing, Some(now), now + MS * 180);
        assert_eq!(controller.min_rtt(), Some(MS * 30));
    }

    #[test]
    fn reports_stopping_stops_pacing() {
        let now = Instant::now();
        let mut controller = RateController::default();
        controller.on_report(0, &report(10, 0), &timing(1e6), None, now);
        assert!(controller.pacing_rate(now + FEEDBACK_TIMEOUT).is_some());
        assert_eq!(controller.pacing_rate(now + FEEDBACK_TIMEOUT + MS), None);
        assert_eq!(controller.bandwidth(), None);
    }

    #[test]
    fn history_finds_send_times() {
        let now = Instant::now();
        let mut history = SendHistory::default();
        for id in 10..20 {
            history.record(id, now + MS * id as u32);
        }
        assert_eq!(history.sent_at(15), Some(now + MS * 15));
        assert_eq!(history.sent_at(9), None);
        // Entries older than the lifetime go.
        history.record(20, now + HISTORY_LIFETIME + MS * 16);
        assert_eq!(history.sent_at(15), None);
        assert_eq!(history.sent_at(16), Some(now + MS * 16));
    }

    #[test]
    fn pacer_spaces_packets_and_limits_bursts() {
        let now = Instant::now();
        let mut pacer = Pacer::default();
        assert_eq!(pacer.wait_until(now), None);
        // 1 MB/s: a 1000-byte packet every millisecond.
        let rate = Some(1e6);
        pacer.sent(1000, rate, now);
        // After an idle start, 3 ms of credit (at least two full packets)
        // lets four packets go at once.
        for _ in 0..3 {
            assert_eq!(pacer.wait_until(now), None);
            pacer.sent(1000, rate, now);
        }
        assert_eq!(pacer.wait_until(now), Some(now + MS));
        pacer.sent(1000, rate, now + MS);
        assert_eq!(pacer.wait_until(now + MS), Some(now + MS * 2));
        // A long pause does not turn into a long burst.
        let later = now + Duration::from_secs(1);
        pacer.sent(1000, rate, later);
        let mut burst = 1;
        while pacer.wait_until(later).is_none() {
            pacer.sent(1000, rate, later);
            burst += 1;
        }
        assert_eq!(burst, 4);
        // Unpaced sending clears the schedule.
        pacer.sent(1000, None, later);
        assert_eq!(pacer.wait_until(later), None);
    }

    #[test]
    fn late_timers_earn_more_credit() {
        let now = Instant::now();
        let mut pacer = Pacer::default();
        for _ in 0..32 {
            pacer.woke(now, now + MS * 15);
        }
        // With a timer that wakes 15 ms late, the credit grows to its 20 ms
        // limit, so the writer can catch up after each wakeup.
        let rate = Some(1e6);
        let mut burst = 0;
        while pacer.wait_until(now).is_none() {
            pacer.sent(1000, rate, now);
            burst += 1;
        }
        assert_eq!(burst, 21);
    }
}
