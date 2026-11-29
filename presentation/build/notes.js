// Speaker notes: the spoken script, one entry per slide. Target pace: about 130 words per minute.
module.exports = {
  1: `[ABED, 0:00 to 0:20]
Good morning Doctor Taher, good morning everyone. We are Group 11. Our project is a complete data platform on the public complaint database of the American Consumer Financial Protection Bureau, for checking and savings accounts. I am Abed; with me are Noura, Ghadi and Wassim. Ghandi led data acquisition; he is unwell today, so I will present his part.`,

  2: `[ABED, 0:20 to 1:00]
The brief asks for an end-to-end platform: a historical load, a scheduled incremental collector, Spark processing, MongoDB, and a dashboard.
The source is large: the bulk archive holds 19.5 million complaints across all financial products. Our product, checking and savings accounts, is 503,228 of them, from March 2012 to last week.
Remember that number. Our main engineering claim is that it is the same in every layer: raw, staged, curated, MongoDB, and every aggregate.
And we publish only aggregates: no narratives, no personal data, and no ranking of banks.`,

  3: `[ABED, 1:00 to 1:50]
This is the architecture. Everything runs in Docker Compose on this laptop, with a budget of zero.
Data come from two sources: the bulk archive and the search API. A Python collector writes them, untouched, into MinIO, which is our S3-compatible data lake. PySpark reads the raw layer, cleans it, and writes a curated Parquet dataset plus aggregates. Those are loaded into MongoDB, and Streamlit reads MongoDB.
Three rules hold the design together. One: raw first. Nothing is processed before it is stored with a checksum and a manifest. Two: the curated dataset is a pure function of the raw layer, so any run can be rebuilt and a replay cannot inflate counts. Three: publish last. A pointer file and an atomic collection swap mean a reader never sees half a dataset.`,

  4: `[ABED, presenting Ghandi's part, 1:50 to 2:40]
Acquisition has two modes.
The historical load streams the 373 megabyte archive into MinIO, extracts the 5.9 gigabyte CSV, then reads both objects back to verify size and SHA-256. It takes under six minutes. Run it again and it answers: already ingested.
The incremental collector keeps a high-water mark on the received date. Each run starts a few days before the mark, because the CFPB publishes records late. Retries are bounded, and a failed run never moves the mark.
The proof: we collected the last nine days live from the API. 392 records came back. All 392 were already in the archive, so after deduplication the curated count did not move by a single row. We then collected the same window a second time, and a scheduled cycle re-read fifteen thousand records over its sixty-day overlap. Each time: zero inserted, zero updated, 503,228 unchanged.`,

  5: `[GHADI, 2:40 to 3:40]
Thank you Abed. Spark is where raw rows become trustworthy data.
The job reads 19.5 million rows with an explicit schema and keeps our product. With the three API collections that is 519,100 inputs. It removes 15,872 exact duplicates and rejects nothing, which leaves 503,228. Inputs minus rejects minus duplicates equals output: the run balances, and the job checks this itself.
The hard part was the taxonomy. In April 2017 the CFPB renamed the product and replaced its issue list. We mapped both lists to six issue groups in a versioned YAML file, and we document it as our judgement, not as a CFPB fact.
Before publishing there is a quality gate. A blocking check stops the pipeline with exit code 2 and nothing is loaded. A warning is only reported. Today every blocking check passes and one warning fires: five real complaints have an empty issue.`,

  6: `[WASSIM, 3:40 to 4:35]
The curated data are served from MongoDB.
There is one document per complaint with a unique index on the complaint ID, and four small aggregate collections for the dashboard. Loading is idempotent: we upsert only documents whose record hash changed, so a repeat load takes under a minute instead of about three, and the aggregates are rebuilt aside and swapped in atomically.
The brief asks for a before and after index comparison. We ran each query nine times on the same data, without and with its index, and kept the explain plans. A monthly trend for one state drops from over 400 milliseconds to about 30, because it is answered from the index alone. The benchmark also replays the queries the dashboard really sends.
And one index does not help: the most common response category matches half of the collection. We kept that result in the report, because it shows when an index is not worth its cost.`,

  7: `[NOURA, 4:35 to 5:40]
We wrote five questions before producing any result. Two of them are answered live in the dashboard.
Question one, volume. Complaints grew from about 13 thousand in 2013 to 84 thousand in 2025. A large part of the 2025 figure is one month: January 2025 alone has more than 18 thousand complaints.
Question two, issues. Managing the account is the largest group, 42 percent. Payments rose from 9 to 15 percent across the 2017 form change, and we say clearly that a form change can move shares by itself.
Question three, states. California is first by count but eleventh per hundred thousand residents. The District of Columbia is thirty-third by count and first by rate. Raw counts mostly reproduce population.
Questions four and five. 77 percent of complaints are closed with an explanation and almost 99 percent are answered on time. Volume is concentrated: ten company labels hold 64 percent. That reflects their size. It is not a ranking of quality, and nothing here is causal.`,

  8: `[ABED, demo, 5:40 to 9:10. Follow docs/demo-runbook.md; the lines below are what to say.]
Now the live system.
Step one, status. One command asks every layer for its count. Raw archive, curated Parquet, MongoDB, and the four aggregates: 503,228 everywhere.
Step two, replay. I ran the incremental collector again on a window that was already collected. Look at the summary: records collected, zero new complaints, the count is unchanged. That is idempotency.
Step three, bad records. This fixture holds seventeen deliberately broken rows: a missing ID, an impossible date, an invalid state, duplicates. The job prints one reject reason per row and keeps eight.
Step four, an aggregation query with its explain plan: index scan, zero documents examined.
Step five, the dashboard. The badge says how fresh the data are. This blue box is our first declared question, answered from the live database. Here is the January 2025 spike. Issue composition answers the second question, legacy against current taxonomy. I filter on California, and the filter follows me to every page. And this page shows the reconciliation and the quality checks of the latest run.`,

  9: `[GHADI, 9:10 to 9:35]
Why should you trust these numbers? The repository has more than eight hundred automated tests, including an end-to-end test that runs the whole pipeline on a sample and compares every layer. GitHub Actions runs them on every push. And every defect we found is written in a defects log, with what we did about it.`,

  10: `[NOURA, 9:35 to 10:00]
To close: we can describe complaints, not banks. Complaints are not a sample of customers, the 2017 change limits comparisons, and recent months are still filling in.
At larger scale the same Spark jobs move to a cluster and the scheduler becomes an orchestrator; the design does not change.
Thank you. We are happy to take your questions.`,
};
