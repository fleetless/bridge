# SPDX-License-Identifier: Apache-2.0
"""JobManager in isolation — no rclpy; it never touches a ROS object
(ros_runtime.py owns those). Just the bookkeeping: which job runs which
slug, and what `hello.active_jobs` says."""

import asyncio

from fleetless_bridge import jobs as jobs_module
from fleetless_bridge.jobs import MAX_HELD_SENT_ENDS, SENT_END_PROOF_MARGIN_S, JobManager, JobUpdate


def test_a_started_job_is_the_running_job_for_its_slug():
    jobs = JobManager()
    jobs.start("job-1", "drive_to", "action")
    assert jobs.running_job_id("drive_to") == "job-1"


def test_a_slug_with_no_job_has_none_running():
    jobs = JobManager()
    assert jobs.running_job_id("drive_to") is None


def test_a_started_job_has_fleetless_origin():
    jobs = JobManager()
    jobs.start("job-1", "drive_to", "action")
    assert jobs.origin_of("job-1") == "fleetless"


def test_origin_of_an_unknown_job_id_is_none():
    assert JobManager().origin_of("no-such-job") is None


def test_register_external_is_the_running_job_for_its_slug_with_external_origin():
    jobs = JobManager()
    jobs.register_external("ext-1", "count")
    assert jobs.running_job_id("count") == "ext-1"
    assert jobs.origin_of("ext-1") == "external"
    assert jobs.active_jobs() == [("ext-1", "count", "running")]


def test_register_external_is_idempotent_for_the_same_job_id():
    jobs = JobManager()
    jobs.register_external("ext-1", "count")
    jobs.register_external("ext-1", "count")
    assert jobs.tracked_count() == 1


def test_an_external_job_settles_and_frees_its_slug_the_same_way_as_an_own_job():
    jobs = JobManager()
    jobs.register_external("ext-1", "count")
    jobs.finish("ext-1", "cancelled")
    assert jobs.running_job_id("count") is None
    assert jobs.origin_of("ext-1") is None


def test_finishing_a_job_clears_it_from_its_slug():
    jobs = JobManager()
    jobs.start("job-1", "drive_to", "action")
    jobs.finish("job-1", "succeeded")
    assert jobs.running_job_id("drive_to") is None


def test_active_jobs_names_slug_and_state_for_every_job_still_held():
    jobs = JobManager()
    jobs.start("job-1", "drive_to", "action")
    jobs.start("job-2", "reset-odom", "service")
    jobs.finish("job-2", "succeeded")
    # job-2 retires the instant `finish` (delivery) confirms it — see
    # test_finish_retires_the_job_entirely below.
    assert jobs.active_jobs() == [("job-1", "drive_to", "running")]


def test_a_fresh_manager_has_no_active_jobs():
    assert JobManager().active_jobs() == []


def test_slug_for_names_the_slug_of_a_held_job():
    jobs = JobManager()
    jobs.start("job-1", "drive_to", "action")
    assert jobs.slug_for("job-1") == "drive_to"


def test_slug_for_of_an_unknown_job_id_is_none():
    assert JobManager().slug_for("no-such-job") is None


def test_slug_for_of_a_delivered_job_is_none():
    jobs = JobManager()
    jobs.start("job-1", "drive_to", "action")
    jobs.finish("job-1", "succeeded")
    assert jobs.slug_for("job-1") is None


def test_tracked_count_reflects_every_job_still_held():
    """`tracked_count()` bounds `RosRuntime`'s admission guard — a
    terminal-but-undelivered job (still owed a report) counts the same as
    a running one, and stops counting the instant `finish` retires it."""
    jobs = JobManager()
    assert jobs.tracked_count() == 0
    jobs.start("job-1", "drive_to", "action")
    assert jobs.tracked_count() == 1
    jobs.start("job-2", "reset-odom", "service")
    assert jobs.tracked_count() == 2

    async def scenario():
        loop = asyncio.get_event_loop()
        jobs.emit(
            loop,
            JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=1),
        )
        await asyncio.wait_for(jobs.updates.get(), timeout=1.0)

    asyncio.run(scenario())
    # Terminal but not yet delivered — still counted.
    assert jobs.tracked_count() == 2

    jobs.finish("job-1", "succeeded")
    assert jobs.tracked_count() == 1  # retired, no longer held


def test_starting_the_same_job_id_twice_is_a_no_op():
    # A redelivered invoke (e.g. a reconnect race) must not stomp an
    # already-tracked job or duplicate its slug entry.
    jobs = JobManager()
    jobs.start("job-1", "drive_to", "action")
    jobs.start("job-1", "drive_to", "action")
    assert jobs.active_jobs() == [("job-1", "drive_to", "running")]


def test_finishing_an_unknown_job_id_does_not_raise():
    JobManager().finish("no-such-job", "failed")  # must not raise


def test_finish_retires_the_job_entirely():
    """`finish` (reached only via `mark_delivered`) removes the record,
    not just flips a state field — keeps `_jobs` from growing for the
    life of the process."""
    jobs = JobManager()
    jobs.start("job-1", "drive_to", "action")
    jobs.finish("job-1", "succeeded")
    assert jobs.active_jobs() == []


def test_emit_alone_queues_the_update_but_does_not_yet_retire_the_job():
    """`emit` only queues the frame and records the state — a queued-but-
    undelivered terminal update must not retire the job yet: one that
    finishes while disconnected stays named in `active_jobs` until its
    outcome reaches the cloud."""

    async def scenario():
        jobs = JobManager()
        jobs.start("job-1", "drive_to", "action")
        loop = asyncio.get_event_loop()
        jobs.emit(
            loop,
            JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=1),
        )
        update = await asyncio.wait_for(jobs.updates.get(), timeout=1.0)
        return jobs, update

    jobs, update = asyncio.run(scenario())
    assert update.state == "succeeded"
    # Still held — queued, not yet confirmed delivered.
    assert jobs.running_job_id("drive_to") == "job-1"
    assert jobs.active_jobs() == [("job-1", "drive_to", "succeeded")]


def test_emit_reports_the_terminal_state_immediately_not_running():
    """The bridge's own answer must be visible to `active_jobs()` as soon
    as it's known — a job that has in fact succeeded, but whose
    `job_update` frame is unsent, is named `succeeded` here, not
    `running`. Reporting `running` for a job the bridge knows is done is
    exactly the asserted-but-unverified state this settlement removes."""

    async def scenario():
        jobs = JobManager()
        jobs.start("job-1", "drive_to", "action")
        loop = asyncio.get_event_loop()
        jobs.emit(
            loop,
            JobUpdate(
                job_id="job-1",
                slug="drive_to",
                state="failed",
                timestamp_ms=1,
                error=("action_failed", "boom"),
            ),
        )
        return jobs

    jobs = asyncio.run(scenario())
    assert jobs.active_jobs() == [("job-1", "drive_to", "failed")]


def test_mark_delivered_retires_the_job_once_its_terminal_update_is_sent():
    async def scenario():
        jobs = JobManager()
        jobs.start("job-1", "drive_to", "action")
        loop = asyncio.get_event_loop()
        update = JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=1)
        jobs.emit(loop, update)
        await asyncio.wait_for(jobs.updates.get(), timeout=1.0)
        jobs.mark_delivered(update)
        return jobs

    jobs = asyncio.run(scenario())
    assert jobs.running_job_id("drive_to") is None
    assert jobs.active_jobs() == []


def test_a_terminal_update_that_never_gets_delivered_leaves_the_job_active_forever():
    """Reproduced directly: a job that finishes while disconnected must
    not be reported lost on a queued-but-undelivered update alone."""

    async def scenario():
        jobs = JobManager()
        jobs.start("job-1", "drive_to", "action")
        loop = asyncio.get_event_loop()
        jobs.emit(
            loop,
            JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=1),
        )
        # No mark_delivered — as if the connection never came back.
        return jobs

    jobs = asyncio.run(scenario())
    assert jobs.active_jobs() == [("job-1", "drive_to", "succeeded")]


def test_mark_delivered_of_a_non_terminal_update_does_nothing():
    async def scenario():
        jobs = JobManager()
        jobs.start("job-1", "drive_to", "action")
        loop = asyncio.get_event_loop()
        update = JobUpdate(job_id="job-1", slug="drive_to", state="running", timestamp_ms=1)
        jobs.emit(loop, update)
        await asyncio.wait_for(jobs.updates.get(), timeout=1.0)
        jobs.mark_delivered(update)
        return jobs

    jobs = asyncio.run(scenario())
    assert jobs.active_jobs() == [("job-1", "drive_to", "running")]


def test_emit_of_a_running_update_leaves_the_job_active():
    async def scenario():
        jobs = JobManager()
        jobs.start("job-1", "drive_to", "action")
        loop = asyncio.get_event_loop()
        jobs.emit(
            loop,
            JobUpdate(
                job_id="job-1",
                slug="drive_to",
                state="running",
                timestamp_ms=1,
                feedback={"distance": 1.0},
                progress=0.2,
            ),
        )
        await asyncio.wait_for(jobs.updates.get(), timeout=1.0)
        return jobs

    jobs = asyncio.run(scenario())
    assert jobs.running_job_id("drive_to") == "job-1"
    assert jobs.active_jobs() == [("job-1", "drive_to", "running")]


def test_terminal_updates_across_many_jobs_never_drop_and_deliver_in_order():
    """Results (2m): unbounded, drop-nothing, arrival order — exactly as
    before the coalescing change, because a terminal update is never a
    marker candidate (`_push` only treats `state in _TERMINAL_STATES` this
    way; see the "same job coalesces" test below for the other half)."""

    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        for i in range(50):
            jobs.updates.put_threadsafe(
                loop,
                JobUpdate(
                    job_id="job-{}".format(i), slug="drive_to", state="succeeded", timestamp_ms=i
                ),
            )
        received = [await jobs.updates.get() for _ in range(50)]
        return received

    received = asyncio.run(scenario())
    assert [u.timestamp_ms for u in received] == list(range(50))


def test_non_terminal_updates_for_the_same_job_coalesce_to_the_latest():
    """2m: opposite of the terminal case above, and the fix's whole
    point — 50 feedback frames for one disconnected job must not become
    50 queued frames. Only the latest is delivered; the other 49 are
    genuinely gone, not summarized (see `JobUpdateQueue`'s docstring for
    why that trade is right)."""

    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        for i in range(50):
            jobs.updates.put_threadsafe(
                loop,
                JobUpdate(
                    job_id="job-1",
                    slug="drive_to",
                    state="running",
                    timestamp_ms=i,
                    feedback={"step": i},
                ),
            )
        await asyncio.sleep(0)  # let every threadsafe callback land before get()
        received = await jobs.updates.get()
        assert jobs.updates.empty()  # nothing else queued — all 50 collapsed into this one
        return received

    received = asyncio.run(scenario())
    assert received.timestamp_ms == 49
    assert received.feedback == {"step": 49}


def test_a_terminal_update_collapses_a_pending_non_terminal_marker_for_the_same_job():
    """The dead-zone-collapse fix: a job that heartbeats a few times while
    disconnected and then genuinely finishes must deliver its terminal
    update alone on reconnect — not the stale `running` marker first,
    contradicted by the real outcome right behind it."""

    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        jobs.updates.put_threadsafe(
            loop,
            JobUpdate(
                job_id="job-1", slug="drive_to", state="running", timestamp_ms=1, progress=0.3
            ),
        )
        jobs.updates.put_threadsafe(
            loop,
            JobUpdate(
                job_id="job-1", slug="drive_to", state="running", timestamp_ms=2, progress=0.6
            ),
        )
        jobs.updates.put_threadsafe(
            loop,
            JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=3),
        )
        await asyncio.sleep(0)  # let every threadsafe callback land before get()
        received = await jobs.updates.get()
        assert jobs.updates.empty()  # exactly one job_update — the terminal one
        return received

    received = asyncio.run(scenario())
    assert received.state == "succeeded"
    assert received.timestamp_ms == 3


def test_a_terminal_update_for_one_job_does_not_touch_another_jobs_marker():
    """The collapse is per-job — a second job's own pending non-terminal
    marker must survive a first job's terminal update landing beside it."""

    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="running", timestamp_ms=1)
        )
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-2", slug="dock", state="running", timestamp_ms=2)
        )
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=3)
        )
        await asyncio.sleep(0)
        received = [await jobs.updates.get() for _ in range(2)]
        assert jobs.updates.empty()
        return received

    received = asyncio.run(scenario())
    by_job = {u.job_id: u for u in received}
    assert by_job["job-1"].state == "succeeded"
    assert by_job["job-2"].state == "running"


def test_requeue_front_of_a_stale_non_terminal_update_is_dropped_if_a_terminal_superseded_it():
    """The other half of the collapse race `requeue_front` has to resolve:
    `get()` already removed job-1's marker and dict entry, so a *terminal*
    update for the same job landing before the failed send is requeued
    finds nothing to collapse against in `_push` and is queued plainly.
    Requeuing the stale `running` copy afterward must not let it jump back
    in front of that terminal update."""

    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="running", timestamp_ms=1)
        )
        stale = await jobs.updates.get()  # the send for this one "fails"
        # The job's real outcome lands for real while the failed send is in flight.
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=2)
        )
        await asyncio.sleep(0)  # let the threadsafe callback land
        jobs.updates.requeue_front(stale)
        received = await jobs.updates.get()
        assert jobs.updates.empty()  # the stale running copy did not also queue itself
        return received

    received = asyncio.run(scenario())
    assert received.state == "succeeded"
    assert received.timestamp_ms == 2


def test_requeue_front_of_a_terminal_update_puts_it_back_ahead_of_the_rest():
    # This is what a failed send does (client.py's _pump_jobs): get()
    # already dequeued the update, the send failed, and it must go back
    # where it would have been handed out next — not behind updates that
    # arrived after it. Two different jobs, so this is about ordering, not
    # coalescing (see the non-terminal requeue tests below for that).
    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=1)
        )
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-2", slug="dock", state="succeeded", timestamp_ms=2)
        )
        dequeued = await jobs.updates.get()  # job-1 — the send for this one "fails"
        jobs.updates.requeue_front(dequeued)
        return [await jobs.updates.get() for _ in range(2)]

    received = asyncio.run(scenario())
    assert [u.job_id for u in received] == ["job-1", "job-2"]


def test_requeue_front_of_a_non_terminal_update_puts_it_back_when_nothing_superseded_it():
    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="running", timestamp_ms=1)
        )
        dequeued = await jobs.updates.get()  # the send for this one "fails"
        jobs.updates.requeue_front(dequeued)
        return await jobs.updates.get()

    received = asyncio.run(scenario())
    assert received.timestamp_ms == 1


def test_requeue_front_of_a_stale_non_terminal_update_is_dropped_if_superseded():
    """The race `requeue_front` resolves: `get()` already removed job-1's
    marker and `_pending_feedback` entry, so a fresher feedback frame for
    the same job — arriving before the failed send is requeued, since
    `_pump_jobs` awaits `ws.send()` between the two — finds nothing to
    coalesce against and installs its own marker and entry. Requeuing the
    stale copy must not double-queue or clobber the newer one; it must
    simply lose, as if it had arrived first and been superseded."""

    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="running", timestamp_ms=1)
        )
        stale = await jobs.updates.get()  # the send for this one "fails"
        # A fresher feedback frame for the same job lands before the requeue.
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="running", timestamp_ms=2)
        )
        await asyncio.sleep(0)  # let the threadsafe callback land
        jobs.updates.requeue_front(stale)
        received = await jobs.updates.get()
        assert jobs.updates.empty()  # the stale copy did not also queue itself
        return received

    received = asyncio.run(scenario())
    assert received.timestamp_ms == 2


def test_a_fresh_queue_is_empty():
    assert JobManager().updates.empty() is True


def test_a_queue_with_a_pending_update_is_not_empty():
    async def scenario():
        jobs = JobManager()
        loop = asyncio.get_event_loop()
        jobs.updates.put_threadsafe(
            loop, JobUpdate(job_id="job-1", slug="drive_to", state="running", timestamp_ms=1)
        )
        await asyncio.sleep(0)  # let the threadsafe callback land
        return jobs.updates.empty()

    assert asyncio.run(scenario()) is False


def test_one_of_several_jobs_on_a_slug_ending_does_not_free_the_slug():
    """An action can run several goals at once — an own job beside an
    external goal, or several external goals. The slug index used to hold
    one job id per slug, so the second registration overwrote the first
    and the first one's delivery freed the slug while the other job still
    ran: the busy guard let a new goal through and cancel-by-slug found
    nothing."""
    jobs = JobManager()
    jobs.start("own", "count", "action")
    jobs.register_external("ext", "count")
    assert jobs.job_ids_on("count") == ["own", "ext"]
    jobs.finish("ext", "succeeded")
    assert jobs.running_job_id("count") == "own"
    assert jobs.job_ids_on("count") == ["own"]
    jobs.finish("own", "succeeded")
    assert jobs.running_job_id("count") is None
    assert jobs.job_ids_on("count") == []


def test_on_finished_is_called_once_a_jobs_end_is_confirmed_not_when_it_is_sent():
    """fleetless/fleetless#1487: a send into a silently dead link succeeds,
    so `mark_delivered` retires the job (the slug is free) but keeps what a
    restart needs; only the confirmation lets `on_finished` drop it."""
    jobs = JobManager()
    retired = []
    jobs.on_finished = retired.append
    jobs.start("job-1", "drive_to", "action")
    running = JobUpdate(job_id="job-1", slug="drive_to", state="running", timestamp_ms=1)
    jobs.mark_delivered(running)
    end = JobUpdate(job_id="job-1", slug="drive_to", state="succeeded", timestamp_ms=2)
    jobs.mark_delivered(end)
    jobs.hold_sent_end(end, now=100.0)
    assert retired == []
    assert jobs.running_job_id("drive_to") is None
    jobs.confirm_delivered("job-1")
    assert retired == ["job-1"]


def _sent(jobs, job_id, slug, now, state="succeeded"):
    update = JobUpdate(job_id=job_id, slug=slug, state=state, timestamp_ms=int(now * 1000))
    jobs.start(job_id, slug, "action")
    jobs.mark_delivered(update)
    jobs.hold_sent_end(update, now=now)
    return update


def test_a_held_end_is_confirmed_by_a_frame_past_the_idle_timeout_and_the_margin():
    jobs = JobManager()
    retired = []
    jobs.on_finished = retired.append
    _sent(jobs, "job-1", "a", now=100.0)
    later = 100.0 + 30.0 + SENT_END_PROOF_MARGIN_S
    assert jobs.confirm_sent_ends(later - 0.01, idle_timeout_s=30.0) == []
    assert retired == []
    assert jobs.confirm_sent_ends(later, idle_timeout_s=30.0) == ["job-1"]
    assert retired == ["job-1"]
    assert jobs.sent_end_of("job-1") is None


def test_unproved_ends_go_back_to_the_front_in_send_order_once():
    jobs = JobManager()
    first = _sent(jobs, "job-1", "a", now=100.0)
    second = _sent(jobs, "job-2", "b", now=101.0)
    queued = JobUpdate(job_id="job-3", slug="c", state="running", timestamp_ms=1)
    jobs.updates.requeue_front(queued)
    assert jobs.requeue_sent_ends() == 2
    # Already back in the queue: a second session end puts nothing back twice.
    assert jobs.requeue_sent_ends() == 0
    assert [jobs.updates.try_get() for _ in range(3)] == [first, second, queued]
    # Still held, so a job_query is answered from it, until it is sent and proved.
    assert jobs.sent_end_of("job-1") is first


def test_a_requeued_end_is_not_confirmed_until_it_is_sent_again():
    jobs = JobManager()
    end = _sent(jobs, "job-1", "a", now=100.0)
    jobs.requeue_sent_ends()
    assert jobs.confirm_sent_ends(1000.0, idle_timeout_s=30.0) == []
    jobs.hold_sent_end(end, now=1000.0)
    proved = 1000.0 + 30.0 + SENT_END_PROOF_MARGIN_S
    assert jobs.confirm_sent_ends(proved, idle_timeout_s=30.0) == ["job-1"]


def test_the_slug_takes_a_new_job_right_after_its_end_is_sent():
    """Holding a sent end must not hold the slug: a new invoke on it right
    after the send is accepted, not refused busy for the proof window."""
    jobs = JobManager()
    _sent(jobs, "job-1", "count", now=100.0)
    assert jobs.running_job_id("count") is None
    assert jobs.active_jobs() == []
    jobs.start("job-2", "count", "action")
    assert jobs.running_job_id("count") == "job-2"


def test_a_refused_frame_is_confirmed_at_once_and_a_non_terminal_one_never_held():
    jobs = JobManager()
    retired = []
    jobs.on_finished = retired.append
    running = JobUpdate(job_id="job-1", slug="a", state="running", timestamp_ms=1)
    jobs.hold_sent_end(running, now=1.0)
    assert jobs.sent_end_of("job-1") is None
    jobs.give_up_end(JobUpdate(job_id="job-2", slug="b", state="failed", timestamp_ms=1))
    jobs.give_up_end(None)
    assert retired == ["job-2"]


def test_past_the_cap_the_oldest_held_end_is_confirmed_unproved(monkeypatch):
    warnings = []

    class _Log:
        def warning(self, fmt, *args):
            warnings.append(fmt % args)

        def info(self, fmt, *args):
            pass

    monkeypatch.setattr(jobs_module, "log", _Log())
    jobs = JobManager()
    retired = []
    jobs.on_finished = retired.append
    for i in range(MAX_HELD_SENT_ENDS + 1):
        _sent(jobs, "job-{}".format(i), "s{}".format(i), now=float(i))
    assert retired == ["job-0"]
    assert jobs.sent_end_of("job-0") is None
    assert jobs.sent_end_of("job-{}".format(MAX_HELD_SENT_ENDS)) is not None
    # Said, not silent (review r-1487-d2): one warning, naming the job.
    assert len(warnings) == 1 and "'job-0'" in warnings[0]


def test_hello_jobs_leave_external_jobs_out():
    """`hello.active_jobs` has no `origin`, and the cloud keeps external
    jobs in memory only: naming one there hands its reconciliation an id
    it cannot place. The heartbeat reports it again, with its origin."""
    jobs = JobManager()
    jobs.start("own", "count", "action")
    jobs.register_external("ext", "count")
    assert jobs.hello_jobs() == [("own", "count", "running")]
    assert jobs.active_jobs() == [("own", "count", "running"), ("ext", "count", "running")]
