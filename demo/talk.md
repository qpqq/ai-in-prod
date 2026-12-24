# Incident Investigator

Use the arrow keys to change slides. Press Space for the highlighted action. N opens a separate speaker window. Share only the presentation window. F toggles full screen.

## 1. Incident Investigator | 0:00–0:25

Imagine you’re on call for a platform that handles payments and file uploads. A third of payment requests are failing. What happened, and what should we tell customers?

I built an agent to investigate that alert and draft a public update. I wanted to know whether it could finish the investigation after a worker crash, and who would have to wait during a surge of alerts.

[Advance to the payment alert.]

Source: scenarios/payment.json and scenarios/README.md.

## 2. Why are payments failing? | 0:25–1:55

[Open Status page to show the empty feed. Click Start live investigation.]

The payment platform is fictional. I generated the alert, the logs from three replicas, the Prometheus metrics and the deployment history. They’re files on this machine, so we can investigate the same incident repeatedly.

[Live only. In Replay, use the alternative below.]

Right now my worker is calling DeepSeek V4 Flash through its API. The model picks a tool. The worker reads the files, saves the result and sends it back. DeepSeek decides what to check next.

[If needed, choose Replay, then Play investigation. Say “This is a recorded DeepSeek API run on the same files.” Use Show available steps to skip ahead.]

[Open Read metrics for db_pool_size and Compare revisions if available. Describe the evidence on screen.]

The connection limit drops from a hundred to five per replica. Requests start waiting. A release changed that setting just before the errors started. That makes it a strong suspect.

[Review draft. Read the customer notice, then choose Approve & publish.]

I check the evidence and approve the wording. The status service publishes only the customer update. The technical diagnosis stays private. If the impact is still unclear, I can reject the draft instead. That closes the job without posting. The engineer still owns the incident.

[Optional on a fresh draft. Reject records the reason on the button in one click. Open Status page to show the empty feed.]

Source: results/live/runs.jsonl, first payment run, observations S3 and S6. The live route can vary.

## 3. Where does the investigation live? | 1:55–2:45

I used SQLite for both the queue and the investigation history. On a single host, that lets me commit both changes together.

[Advance through the five steps as you speak.]

A worker claims a step and commits before it calls the model. When the result comes back, the worker saves it and queues the next step in one transaction.

Before that commit, a crash can force us to repeat the call. After it, another worker can pick up where we left off. Waiting for approval leaves the worker free. We store the draft ID and deadline, so even after a restart, a late approval can’t reopen a cancelled or expired job.

Source: src/incident_investigator/services/execution.py and services/scheduling.py.

## 4. What if the worker dies? | 2:45–4:00

[Start the worker. On Replay, say “This is the recorded restart trial.”]

For this experiment I use a simulator to choose the tools. That lets me stop at a precise point. The worker is investigating failed uploads. It has read the logs and saved the first observation, S1.

[Select Kill worker, then pause.]

The process is gone. The next step is still queued in SQLite. Watch the process ID and the log search count.

[Select Restart worker.]

A different process finishes the investigation. It reads the saved logs, checks disk space and prepares a draft. There is still only one log search.

I tested two crash points with DeepSeek. Between steps, the replacement resumed in about eleven milliseconds. During an API call, it took about two minutes. Those are median recovery times.

The difference comes from the two-minute lease on a running step. The new worker waits for it to expire. When it retries, the provider may have already processed the first request.

Source: REPORT.md, section 1. API medians from three trials per crash point, measured from replacement readiness.

## 5. Who waits when the queue fills? | 4:00–5:40

[Select Play. Pause at the burst or use Peak.]

A single incident can trigger a whole burst of alerts. What happens to the other teams when one team floods the queue?

Here, three teams share four worker slots. I used a simulator to replay the same workload under both policies. Team A submits seventy percent of all jobs. The arrival rate jumps from six to thirty jobs per second. Both queues have a limit of a hundred active jobs.

Each mark represents a queued step. The colours show which teams are waiting. Under FIFO, each new step joins the same line. Even a small team can end up waiting behind dozens of steps from A.

Round-robin gives each eligible team a turn. Notice how little blue or green remains in that queue. Most of the backlog now belongs to A.

[Select Latency and resume playback. These curves show the mean for jobs arriving at each point in time. Select Compare means.]

I repeated the comparison four times with matching arrival schedules. For jobs submitted during the burst, the mean time to publication for B and C fell from four and a half seconds to under half a second.

Team A paid for that improvement. Its mean increased to about seven and a half seconds. Round-robin also admitted nineteen fewer jobs overall. I would choose it when protecting smaller teams matters more than maximising throughput.

Source: results/load/201-*.jsonl for queue snapshots. The curves and means use all four pairs in results/load/cohorts.csv. Rejected jobs are excluded from the means.

## 6. What did the experiments show? | 5:40–6:20

A crash between steps costs very little. A crash during a model call can cost a full lease and another API request.

Publication is idempotent. Across five lost replies, retries created zero duplicate incidents.

For this workload I’d choose round-robin to protect smaller teams. It redistributes waiting time, and it can’t interrupt a call already in progress.

The design runs on one host. To scale out, I’d revisit the shared queue and the local locks that limit concurrency.

Thank you. I’m happy to take questions.

Source: REPORT.md, sections 1–3 and the infrastructure guarantees table.
