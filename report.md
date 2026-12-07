# TP07 – Hadoop MapReduce
## Big Data Analytics – Practical Work Report

**University of El Oued**  
Faculty of Exact Sciences – Computer Science  
Master 2 – Artificial Intelligence and Data Science  
**Academic Year:** 2026–2027

---

# 1. Introduction

The objective of this practical work is to understand and implement distributed data processing using Apache Hadoop MapReduce.

The practical work focuses on processing text files and campus event datasets using Python through Hadoop Streaming. It also explores the main components of the Hadoop ecosystem, including HDFS, YARN, and MapReduce.

Several experiments were conducted to understand the MapReduce execution process, optimize intermediate data processing, compare different reducer configurations, and monitor job execution.

# 2. Environment and Tools

The experiments were performed using the following environment:

| Component | Configuration |
|---|---|
| Operating System | Windows 11 with WSL2 Ubuntu |
| Hadoop | 3.5.0 |
| Java | OpenJDK 17 |
| Python | Python 3 |
| Processing Framework | Hadoop MapReduce |
| Storage | HDFS |
| Resource Management | YARN |
| Programming Language | Python |

Hadoop Streaming was used to execute Python mapper and reducer scripts.

# 3. Hadoop Architecture

Hadoop is composed of three main components:

### 3.1 HDFS

Hadoop Distributed File System is responsible for storing large datasets across distributed storage nodes. It provides fault tolerance and reliable data access.

### 3.2 YARN

Yet Another Resource Negotiator manages cluster resources and schedules application execution by allocating containers to processing tasks.

### 3.3 MapReduce

MapReduce is the distributed programming model responsible for processing data through two main functions:

- **Mapper:** Processes input records and generates intermediate key-value pairs.
- **Reducer:** Receives grouped values and performs aggregation.

Therefore, HDFS stores data, YARN manages resources, and MapReduce performs computation.

# 4. Task 2 – WordCount

## 4.1 Objective

The objective of this task is to implement the WordCount algorithm using Hadoop Streaming and Python.

The algorithm calculates the frequency of each word in an input text file.

## 4.2 Implementation

Two Python scripts were developed:

- `wc_mapper.py`
- `wc_reducer.py`

The mapper reads input lines, extracts words, and emits each word with the value 1.

For example:

```text
hadoop       1
mapreduce    1
hadoop       1
data         1
```

The reducer receives words grouped by key and calculates their total frequencies.

## 4.3 Execution Process

The input file was uploaded to HDFS, and the Hadoop Streaming job was executed using the mapper and reducer scripts.

The output was stored in:

```text
/user/delldell/tp07/output/wordcount_result/
```

The final results were verified using the HDFS command-line interface.

## 4.4 Result

The experiment successfully generated the frequency of each unique word.

Some observed results included:

| Word | Frequency |
|---|---:|
| data | 4 |
| hadoop | 2 |
| mapreduce | 2 |
| in | 2 |

The complete output contained 21 unique words.

**Observation:** This experiment demonstrated how Hadoop divides text processing into mapping and reducing phases.

# 5. Task 3 – Campus Event Analytics

## 5.1 Dataset Description

The campus events dataset contains 12 records describing student activities.

The CSV file includes the following fields:

- `event_id`
- `student_id`
- `event_type`
- `department`
- `event_time`

Three analytical objectives were implemented.

## 5.2 Objective A – Count Check-ins by Department

The mapper filters events whose type is `check-in` and emits the department as the key and 1 as the value.

The reducer calculates the total check-ins for each department.

### Results

| Department | Number of Check-ins |
|---|---:|
| Computer Science | 3 |
| Mathematics | 3 |
| Physics | 3 |

**Observation:** The results show an equal number of check-ins across the three departments.

The Mathematics count is 3 because the supplied dataset contains three Mathematics check-in records.

## 5.3 Objective B – Count Events by Type

The second objective counts the occurrence of each event type.

The mapper emits the event type as the key and 1 as the value. The reducer sums the values.

### Results

| Event Type | Count |
|---|---:|
| check-in | 9 |
| library-entry | 1 |
| open-course | 2 |

**Observation:** Check-in is the most frequent event type in the dataset.

## 5.4 Objective C – Identify Late Check-ins

The third objective identifies check-in events occurring after 08:15 UTC.

The mapper filters records according to the event type and timestamp. It emits the student ID, department, and event timestamp.

The identity reducer forwards the records without aggregation.

The expected late check-in records are:

| Student ID | Department | Event Time |
|---|---|---|
| S204 | Mathematics | 08:20 |
| S411 | Computer Science | 08:22 |
| S204 | Mathematics | 08:30 |
| S204 | Mathematics | 08:40 |

**Observation:** Four records satisfy the late check-in condition.

# 6. Task 4 – MapReduce Optimization Experiments

This task investigates how the number of reducers, combiners, and input size affect MapReduce execution.

## 6.1 Experiment A – One Reducer vs. Two Reducers

The department aggregation job was executed using one reducer and then using two reducers.

The results were identical:

| Department | One Reducer | Two Reducers |
|---|---:|---:|
| Computer Science | 3 | 3 |
| Mathematics | 3 | 3 |
| Physics | 3 | 3 |

With one reducer, all department keys are processed by a single reducer.

With two reducers, the partitioner distributes keys between two reducers, producing separate output part files.

**Observation:** Both configurations produce the same final aggregation results. However, using more reducers does not necessarily improve execution time for a small dataset.

## 6.2 Experiment B – Using a Combiner

A combiner was added to perform local aggregation before intermediate data was transferred to reducers.

The same summation logic was used by the combiner and reducer.

### Observed Counters

| Counter | Value |
|---|---:|
| Map output records | 9 |
| Combine input records | 9 |
| Combine output records | 6 |
| Reduce input records | 6 |
| Reduce output records | 3 |

The intermediate records received by reducers decreased from 9 to 6.

The reduction percentage was:

\[
\frac{9-6}{9}\times100=33.3\%
\]

**Observation:** The combiner reduced the number of intermediate records transferred to reducers by approximately 33.3% in this execution.

A combiner is suitable for associative and commutative aggregation operations such as summation. Average calculations require carrying both the sum and count to remain correct.

## 6.3 Experiment C – Map-only Job

The late check-in task was executed without a reducer by setting the reducer count to zero.

The mapper directly generated the output records.

### Observed Results

| Metric | Value |
|---|---:|
| Map tasks | 2 |
| Reduce tasks | 0 |
| Map input records | 13 |
| Map output records | 4 |
| Reduce execution time | 0 ms |

**Observation:** The job successfully generated four late check-in records without launching any reducer.

This demonstrates that a MapReduce job can operate in map-only mode when no aggregation is required.

## 6.4 Experiment D – Large Dataset

A larger dataset was generated by repeating the original campus events while assigning unique event IDs.

The resulting dataset contained 10,008 data records and one header line.

### Dataset Information

| Metric | Value |
|---|---:|
| Data records | 10,008 |
| Total lines | 10,009 |
| HDFS file size | 536.5 KB |
| Number of input splits | 2 |

The department aggregation job was executed using two mapper tasks and one reducer.

### Execution Counters

| Metric | Value |
|---|---:|
| Map tasks | 2 |
| Reduce tasks | 1 |
| Map input records | 10,009 |
| Map output records | 7,506 |
| Reduce input records | 7,506 |
| Reduce output records | 3 |
| Total map task time | 9,902 ms |
| Total reduce task time | 3,188 ms |

The expected department counts are:

| Department | Count |
|---|---:|
| Computer Science | 2,502 |
| Mathematics | 2,502 |
| Physics | 2,502 |

**Observation:** Hadoop successfully processed the larger dataset and produced three aggregated department results.

The reported map and reduce times represent accumulated task execution times rather than total wall-clock job duration.

# 7. Task 5 – Job Monitoring and Troubleshooting

## 7.1 YARN Application Monitoring

YARN was used to monitor the submitted MapReduce applications.

The following command lists applications in all states:

```bash
yarn application -list -appStates ALL
```

The experiment showed nine applications, all with the following status:

- State: `FINISHED`
- Final State: `SUCCEEDED`
- Progress: `100%`

This confirms that the recorded applications completed successfully.

The status of an individual application can be inspected using:

```bash
yarn application -status APPLICATION_ID
```

The ResourceManager web interface is also available at:

```text
http://localhost:8088
```

## 7.2 Troubleshooting

Two important problems were encountered during the practical work.

### Problem 1 – Hadoop Streaming Environment Configuration

**Problem:** The MapReduce job encountered environment configuration problems.

**Evidence:** The execution logs indicated that the required Hadoop environment variables were not correctly available to the MapReduce application.

**Solution:** The `mapred-site.xml` configuration was corrected to include `HADOOP_MAPRED_HOME` in the ApplicationMaster, mapper, and reducer environments. The job was then executed successfully.

### Problem 2 – Existing Output Directory

**Problem:** Hadoop rejected a job because its output directory already existed.

**Evidence:** The execution reported that the specified output directory already existed.

**Solution:** A new output directory was selected for the next execution to avoid overwriting previous results.

# 8. Answers to Theoretical Questions

## 8.1 Complete MapReduce Data Flow

The complete workflow consists of:

1. Input data is stored in HDFS.
2. InputFormat divides the data into logical input splits.
3. RecordReader converts input data into key-value records.
4. Mappers process records and generate intermediate pairs.
5. An optional combiner performs local aggregation.
6. The partitioner assigns keys to reducers.
7. Shuffle transfers intermediate records to reducers.
8. Sort groups records by key.
9. Reducers perform the final aggregation.
10. OutputFormat writes the final results to HDFS.

## 8.2 Streaming Input and Intermediate Key-Value Types

In the default text input format, Hadoop provides:

- Input key: `LongWritable`, representing the byte offset of a line.
- Input value: `Text`, representing the line content.

In Python Streaming, the mapper reads the input line from standard input.

For WordCount, the mapper emits:

```text
word    1
```

The word is the intermediate key, and 1 is its value.

## 8.3 Shuffle and Sort

Shuffle transfers intermediate records from mappers to reducers according to their partition.

Sort groups records with identical keys.

All values for the same key must reach the same reducer to ensure that the reducer can calculate the complete result for that key.

## 8.4 Partitioner

A partitioner determines which reducer receives each key.

If a custom partitioner sends the same key to multiple reducers, the aggregation can become incomplete because each reducer receives only part of the values.

Therefore, all occurrences of the same key must be assigned to the same reducer.

## 8.5 Combiner

A combiner reduces network traffic by aggregating mapper output locally.

It is safe for operations that satisfy the required associative and commutative aggregation properties and whose intermediate results can be combined repeatedly.

Summation is a suitable example. Average requires carrying sum and count.

## 8.6 Input Splits and Mapper Tasks

Hadoop generally creates one mapper task for each input split.

The number of splits depends on the input file size, block size, input format, and whether the file is splittable.

Therefore, one mapper is not always created for each input file.

In the large dataset experiment, two input splits resulted in two mapper tasks.

## 8.7 Existing Output Directory

Hadoop rejects an existing output directory to prevent accidental overwriting or mixing of results.

A new output directory must be selected for each execution, or the old directory must be removed.

# 9. Comparison Between TP06 and TP07

TP06 used Spark Structured Streaming, while TP07 used Hadoop MapReduce.

| Aspect | TP06 – Spark Structured Streaming | TP07 – Hadoop MapReduce |
|---|---|---|
| Processing model | Stream processing | Batch processing |
| Input source | Kafka topic | CSV files in HDFS |
| Latency | Near-real-time | Batch execution latency |
| State | Supports stateful streaming operations | Typically processes finite input per job |
| Processing | Continuous streaming transformations | Map, Shuffle, Sort, Reduce |
| Main use | Real-time monitoring | Historical data analysis |

Spark Structured Streaming is appropriate for continuous campus event monitoring because it can consume events from Kafka and process them as they arrive.

Hadoop MapReduce is appropriate for large historical datasets because it supports distributed batch processing and aggregation.

## 9.1 Choosing the Appropriate Solution

**Continuous campus alerts:** Spark Structured Streaming is the better choice because it can continuously process incoming Kafka events and generate alerts with low latency.

**Nightly historical analysis:** Hadoop MapReduce is a suitable choice because it processes large datasets stored in HDFS using distributed batch computation.

# 10. Conclusion

This practical work provided an understanding of the Hadoop ecosystem and distributed data processing using Hadoop MapReduce.

The WordCount experiment demonstrated the basic MapReduce programming model. The campus event analytics tasks showed how to filter and aggregate structured CSV data using Python Streaming.

The optimization experiments demonstrated the effects of using multiple reducers, combiners, and map-only jobs. Processing the larger dataset also demonstrated how Hadoop divides input data into multiple mapper tasks and performs distributed aggregation.

Finally, YARN application monitoring provided information about application execution and completion status.

Overall, the practical work demonstrated the usefulness of Hadoop MapReduce for distributed batch processing and highlighted its differences from Spark Structured Streaming, which is more suitable for continuous event processing.

---

**Project:** TP07 – Hadoop MapReduce  
**Module:** Big Data Analytics  
**Academic Year:** 2026–2027