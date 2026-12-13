# Bugs I hit (and how I fixed them)

Keep this honest — interviewers love a good bug story.

| Week | Symptom | Root cause | Fix | How I found it |
|---|---|---|---|---|
| 5 | In a 2 \| 3 network partition, the old leader on the 2-node side still reported itself as leader forever | Plain Raft only steps a leader down when it sees a higher term; on the minority side it never does. It couldn't commit anything, but clients asking it would be misled | Added CheckQuorum (as in etcd): a leader that hasn't heard from a majority within one election timeout steps down. New test `TestLeaderStepsDownWithoutQuorum` | `TestPartition` failed on its first run: `n1 is leader in term 1, expected no leader among [n0 n1]` |
| 6 | Raft commit benchmark: 154 µs per commit with in-memory storage, far slower than expected | `MemoryStorage.StoreEntries` used a full slice expression `s[:n:n]` "to avoid aliasing", which forces `append` to copy the whole log on every call: O(n²) | Plain `append` (nothing else holds the backing array: `LoadEntries` returns a copy). 2.5 µs per commit, 60× faster | Writing a benchmark for the README numbers |
| 7a | `TestGroupFailover` failed 3 times in 60 stress runs: the consumer group stopped with `topic jobs not found` before any failover happened | The group consumer read topic metadata (`ListTopics`) from the first broker in its list, a follower that hadn't yet applied the just-committed `CreateTopic`. Follower reads can lag the leader by a few milliseconds | Metadata the group needs now comes from the leader (`leaderCall`), and `Subscribe` checks with the leader before trusting a follower's "not found". 160/160 runs of the test, then 80/80 of the suite | Stress runs; then made the test report the consumer's own error instead of just timing out |
