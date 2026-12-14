# Schedule checks for the review edition

Run the following command from the paper directory.

~~~sh
python3 -B experiments/interruptions/journal.py
~~~

The [registration record](registrations.json.gz) contains the schedules for eight completed studies. The verifier checks 636 scheduled databases against the evidence, including comparisons of matched profiles, scale, head sorting, scans, WAL choices, partitions, suffix replacement and search continuation. It checks 25 interruption records and verifies that the measured runs retained all previously completed databases. Six unfinished databases were subsequently rerun under the same conditions. The local hashes establish consistency with the schedules and carry no independent timestamp.

The publication inventory covers the completed comparisons. Other work in the development checkout can remain paused and is outside this archive.
