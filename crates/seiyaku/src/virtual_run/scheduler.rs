use std::num::NonZeroU32;

use crate::operation::AttemptId;
use crate::rng::{DeterministicRng, RngStream};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FaultId(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Choice {
    /// Issue a pending attempt, or advance a live attempt by one step.
    Advance(AttemptId),
    /// Ask the executor to try the named fault plan entry once.
    Inject(FaultId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate<T> {
    pub item: T,
    pub weight: NonZeroU32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleError {
    WeightOverflow,
}

/// Inputs the built-in schedulers can report directly to the executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulerReplay<'a> {
    Fixed(&'a [Choice]),
    Seeded(&'a SeededRandom),
}

/// Select one action without calling the adapter. The executor supplies candidates sorted by ID.
pub trait Scheduler {
    fn select(
        &mut self,
        attempts: &[Candidate<AttemptId>],
        faults: &[Candidate<FaultId>],
    ) -> Result<Option<Choice>, ScheduleError>;

    /// A custom scheduler can leave this unset and supply its replay metadata through the harness.
    fn replay_configuration(&self) -> Option<SchedulerReplay<'_>> {
        None
    }
}

/// Use a saved sequence verbatim. The executor validates candidate availability.
#[derive(Debug, Clone)]
pub struct FixedSequence {
    choices: std::vec::IntoIter<Choice>,
}

impl FixedSequence {
    pub const VERSION: &str = "fixed-sequence-v1";

    pub fn new(choices: Vec<Choice>) -> Self {
        Self {
            choices: choices.into_iter(),
        }
    }
}

impl Scheduler for FixedSequence {
    fn select(
        &mut self,
        _attempts: &[Candidate<AttemptId>],
        _faults: &[Candidate<FaultId>],
    ) -> Result<Option<Choice>, ScheduleError> {
        Ok(self.choices.next())
    }

    fn replay_configuration(&self) -> Option<SchedulerReplay<'_>> {
        Some(SchedulerReplay::Fixed(self.choices.as_slice()))
    }
}

/// A weighted scheduler with independently derived attempt and fault streams.
///
/// A fault draw ranges over the fault weights followed by one bucket whose weight is the
/// total attempt weight. If that bucket is selected, the attempt stream chooses the attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeededRandom {
    seed: u64,
    attempts: DeterministicRng,
    faults: DeterministicRng,
}

impl SeededRandom {
    pub const VERSION: &str = "seeded-weighted-v1";
    pub const PRNG_VERSION: &str = DeterministicRng::VERSION;

    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            attempts: DeterministicRng::new(seed, RngStream::Scheduling),
            faults: DeterministicRng::new(seed, RngStream::FaultInjection),
        }
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }
}

impl Scheduler for SeededRandom {
    fn select(
        &mut self,
        attempts: &[Candidate<AttemptId>],
        faults: &[Candidate<FaultId>],
    ) -> Result<Option<Choice>, ScheduleError> {
        let attempt_weight = total_weight(attempts)?;
        if !faults.is_empty() {
            let total = total_weight(faults)?
                .checked_add(attempt_weight)
                .ok_or(ScheduleError::WeightOverflow)?;
            let ticket = draw(&mut self.faults, total);
            if let Some(id) = candidate_at(faults, ticket) {
                return Ok(Some(Choice::Inject(id)));
            }
        }
        if attempts.is_empty() {
            return Ok(None);
        }
        Ok(candidate_at(attempts, draw(&mut self.attempts, attempt_weight)).map(Choice::Advance))
    }

    fn replay_configuration(&self) -> Option<SchedulerReplay<'_>> {
        Some(SchedulerReplay::Seeded(self))
    }
}

fn total_weight<T>(candidates: &[Candidate<T>]) -> Result<u64, ScheduleError> {
    candidates.iter().try_fold(0_u64, |total, candidate| {
        total
            .checked_add(u64::from(candidate.weight.get()))
            .ok_or(ScheduleError::WeightOverflow)
    })
}

fn candidate_at<T: Copy>(candidates: &[Candidate<T>], mut ticket: u64) -> Option<T> {
    for candidate in candidates {
        let weight = u64::from(candidate.weight.get());
        if ticket < weight {
            return Some(candidate.item);
        }
        ticket -= weight;
    }
    None
}

fn draw(rng: &mut DeterministicRng, bound: u64) -> u64 {
    // Reject the incomplete bucket so each ticket has the same number of preimages.
    let threshold = bound.wrapping_neg() % bound;
    loop {
        let value = rng.next_u64();
        if value >= threshold {
            return value % bound;
        }
    }
}
