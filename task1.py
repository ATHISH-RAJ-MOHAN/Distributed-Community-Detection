import time
start = time.time()
#Step-1 (user_id, business_id)
from pyspark import SparkContext
import sys

sc = SparkContext.getOrCreate()
sc.setLogLevel("ERROR")

input_path = sys.argv[2]

# read file
rdd = sc.textFile(input_path)

#remove header
header = rdd.first()

data = rdd.filter(lambda x: x!=header) \
            .map(lambda x: x.split(',')) \
            .map(lambda x: (x[0], x[1]))

        
#Step -2 user_id -> set(businesses)
user_bus = data.groupByKey().mapValues(set)


# Step-3 - graph
from itertools import combinations

threshold = int(sys.argv[1])

#collect to dictionary
user_bus_dict = user_bus.collectAsMap()

#list of users
users = sorted(user_bus_dict.keys())

edges = []
nodes = set()

# generating all users pairs
for u1, u2 in combinations(users, 2):
    if len(user_bus_dict[u1] & user_bus_dict[u2]) >= threshold:
        edges.append((u1, u2))
        edges.append((u2, u1))
        nodes.add(u1)
        nodes.add(u2)
        
        
#Step-4: GraphFrame
from pyspark.sql import SQLContext
from graphframes import GraphFrame

sqlContext = SQLContext(sc)

# create the vertices dataframe
vertices_df = sqlContext.createDataFrame([(u,) for u in nodes], ["id"])

# create the edges dataframe
edges_df = sqlContext.createDataFrame([(u,v) for u,v in edges], ["src", "dst"])

# Build graph
g = GraphFrame(vertices_df, edges_df)

#run LPA - This assigns a community label -> (user_id, label)
result = g.labelPropagation(maxIter = 5)


# Step-5 group users by same label
communities = result.rdd \
                    .map(lambda x:(x["label"], x["id"])) \
                    .groupByKey() \
                    .map(lambda x: sorted(list(x[1])))
                      
            
# Step-6 sort by community size then first user_id :Note Sort secondary first, primary last”
communities = communities.sortBy(lambda x:x[0]) \
                            .sortBy(lambda x:len(x))

# Step-7: Writing
output_path = sys.argv[3]
with open(output_path, 'w') as f:
    for comm in communities.collect():
        line = str(comm)[1:-1] # removes [] for formatting
        f.write(line + "\n")
        
sc.stop()   
end = time.time()