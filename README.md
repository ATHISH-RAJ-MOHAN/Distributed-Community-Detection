# Distributed-Community-Detection

Distributed community detection on Yelp user-business interaction data using Apache Spark, GraphFrames, and a custom implementation of the Girvan-Newman algorithm.

This project builds a user similarity graph from Yelp review interactions and identifies communities using both label propagation and modularity-based graph partitioning techniques.

---

## Features

* Distributed graph processing with Apache Spark
* Community detection using GraphFrames Label Propagation Algorithm (LPA)
* Custom Girvan-Newman implementation
* Edge betweenness centrality computation
* Modularity optimization for community discovery
* Scalable processing of large user-business interaction networks

---

## Project Structure

```text
.
├── task1.py
├── task2.py
├── data/
│   └── ub_sample_data.csv
└── README.md
```

---

## Dataset

Download the Yelp Dataset:

https://www.kaggle.com/datasets/yelp-dataset/yelp-dataset

Create a file named `ub_sample_data.csv` by extracting the `user_id` and `business_id` fields from the Yelp review dataset.

The input file must follow the format below:

```csv
user_id,business_id
39FT2Ui8KUXwmUt6hnwy-g,RJSFI7mxGnkIIKiJCufLkg
39FT2Ui8KUXwmUt6hnwy-g,fThrN4tfupIGetkrz18JOg
39FT2Ui8KUXwmUt6hnwy-g,mvLdgkwBzqllHWHwS-ZZgQ
39FT2Ui8KUXwmUt6hnwy-g,uW6UHfONAmm8QttPkbMewQ
39FT2Ui8KUXwmUt6hnwy-g,T70pMoTP008qYLsIvFCXdQ
39FT2Ui8KUXwmUt6hnwy-g,dJS3iH-odljqWS9MKEFsBA
39FT2Ui8KUXwmUt6hnwy-g,G859H6xfAmVLxbzQgipuoA
39FT2Ui8KUXwmUt6hnwy-g,5CJL_2-XwCGBmOav4mFdYg
```

Each row represents a user-business interaction.

Place the file inside the `data/` directory:

```text
data/
└── ub_sample_data.csv
```

---

## Graph Construction

A graph is constructed where:

* Each node represents a user.
* An edge exists between two users if they have reviewed at least **N common businesses**, where **N** is a configurable threshold.
* The graph is undirected and unweighted.
* Users with no connections are excluded from the graph.

---

## Methods

### Task 1 - Label Propagation Community Detection

The first approach uses GraphFrames and the Label Propagation Algorithm (LPA) to discover communities in the user similarity network.

Workflow:

1. Build the user similarity graph.
2. Run Label Propagation.
3. Group users by community label.
4. Sort and export detected communities.

### Task 2 - Girvan-Newman Community Detection

The second approach implements the Girvan-Newman algorithm from scratch.

Workflow:

1. Construct the user similarity graph.
2. Compute edge betweenness centrality.
3. Remove edges with the highest betweenness.
4. Recompute communities.
5. Evaluate modularity.
6. Select the partition with the highest modularity score.

---

## Requirements

* Python 3.6+
* Apache Spark 3.x
* GraphFrames
* PySpark

Install dependencies:

```bash
pip install pyspark graphframes
```

---

## Running the Project

### Task 1 — Community Detection with GraphFrames

```bash
spark-submit \
--packages graphframes:graphframes:0.8.2-spark3.1-s_2.12 \
task1.py <filter_threshold> data/ub_sample_data.csv communities.txt
```

Example:

```bash
spark-submit \
--packages graphframes:graphframes:0.8.2-spark3.1-s_2.12 \
task1.py 7 data/ub_sample_data.csv communities.txt
```

### Task 2 — Girvan-Newman Community Detection

```bash
spark-submit task2.py \
<filter_threshold> \
data/ub_sample_data.csv \
betweenness.txt \
communities.txt
```

Example:

```bash
spark-submit task2.py \
7 \
data/ub_sample_data.csv \
betweenness.txt \
communities.txt
```

---

## Output

### Communities

```text
'user1', 'user2', 'user3'
'user4', 'user5'
'user6'
```

### Edge Betweenness

```text
('user1', 'user2'), 123.45678
('user2', 'user3'), 98.12345
```

---

## Results

| Task                                 | Runtime            |
| ------------------------------------ | ------------------ |
| Community Detection with GraphFrames | 96,633 ms          |
| Edge Betweenness Computation         | Included in Task 2 |
| Girvan-Newman Community Detection    | 14,689 ms          |

### Overall Performance

* Efficient distributed execution using Apache Spark
* Accurate community discovery using both graph-based approaches

---

## Technologies

* Python
* Apache Spark
* PySpark
* GraphFrames
* Graph Analytics
* Network Science

---

## Applications

* Social network analysis
* Customer segmentation
* Recommendation systems
* User similarity discovery
* Large-scale graph mining
* Community detection in interaction networks

---
