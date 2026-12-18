//! Tracks pool admission and per-slot batches without one timer per slot.

use std::time::Duration;
use tokio::task::Id;
use tokio::time::Instant;

/// Binds current activity and the next admission deadline to one execution slot.
struct Slot {
	active: Option<Id>,
	batch_wait: bool,
	completed: usize,
	available: Instant,
}

/// Owns slot state for a worker's existing asynchronous supervisor.
pub(super) struct WorkerSlots {
	slots: Vec<Slot>,
	limit: usize,
	cooldown: Duration,
}

impl WorkerSlots {
	/// Starts each independent slot, optionally spreading its first claim.
	pub(super) fn new(
		capacity: usize,
		stagger: Option<Duration>,
		limit: usize,
		cooldown: Duration,
	) -> Self {
		let started = Instant::now();
		let slots = (0..capacity)
			.map(|_| {
				let delay = stagger.map_or(Duration::ZERO, |window| {
					let nanos = window.as_nanos().clamp(1, u64::MAX as u128);
					Duration::from_nanos((ulid::Ulid::new().random() % nanos) as u64)
				});
				Slot {
					active: None,
					batch_wait: false,
					completed: 0,
					available: started + delay,
				}
			})
			.collect();
		Self {
			slots,
			limit,
			cooldown,
		}
	}

	/// Selects an available slot or the earliest startup or cooldown deadline.
	pub(super) fn next(&self, now: Instant) -> (Option<usize>, Option<Instant>) {
		let mut deadline: Option<Instant> = None;
		for (index, slot) in self
			.slots
			.iter()
			.enumerate()
			.filter(|(_, slot)| slot.active.is_none())
		{
			if slot.available <= now {
				return (Some(index), None);
			}
			deadline =
				Some(deadline.map_or(slot.available, |previous| previous.min(slot.available)));
		}
		(None, deadline)
	}

	/// Binds the task and lets one sibling waiting after a MariaDB batch check immediately.
	pub(super) fn admit(&mut self, index: usize, task: Id) {
		self.slots[index].active = Some(task);
		self.slots[index].batch_wait = false;
		if !self.cooldown.is_zero() {
			if let Some(parked) = self
				.slots
				.iter_mut()
				.filter(|slot| slot.batch_wait)
				.min_by_key(|slot| slot.available)
			{
				parked.available = Instant::now();
				parked.batch_wait = false;
			}
		}
	}

	/// Releases the exact slot and reports whether its completed attempts fill the batch.
	pub(super) fn finish(&mut self, task: Id, now: Instant) -> bool {
		let slot = self
			.slots
			.iter_mut()
			.find(|slot| slot.active == Some(task))
			.expect("each worker task has an admitted slot");
		slot.active = None;
		slot.completed += 1;
		if slot.completed < self.limit {
			return false;
		}
		slot.completed = 0;
		slot.available = now + self.cooldown;
		slot.batch_wait = !self.cooldown.is_zero();
		true
	}

	/// Ends partial batches after a shared claim finds no work on the selected queues.
	pub(super) fn reset_idle(&mut self, now: Instant) {
		for slot in self
			.slots
			.iter_mut()
			.filter(|slot| slot.active.is_none() && slot.available <= now)
		{
			slot.completed = 0;
		}
	}
}
