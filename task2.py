import sys
import time
from collections import defaultdict, deque
from itertools import combinations

from pyspark import SparkContext

EPS = 1e-12


# Graph construction
def build_graph(sc, input_path, threshold):
    rdd = sc.textFile(input_path)
    header = rdd.first()

    pairs = (
        rdd.filter(lambda row: row != header)
           .map(lambda row: row.split(','))
           .map(lambda x: (x[0], x[1]))
    )

    user_to_businesses = (
        pairs.groupByKey()
             .mapValues(lambda items: set(items))
             .collectAsMap()
    )

    users = sorted(user_to_businesses.keys())
    graph = {u: set() for u in users}

    for u1, u2 in combinations(users, 2):
        common = user_to_businesses[u1] & user_to_businesses[u2]
        if len(common) >= threshold:
            graph[u1].add(u2)
            graph[u2].add(u1)

    graph = {u: nbrs for u, nbrs in graph.items() if nbrs}
    return graph

# GN betweenness calculation
def bfs_layers(root, graph):
    """
    BFS from root.
    Returns:
      level[node]   = BFS depth
      parents[node] = list of parents on shortest paths
      sigma[node]   = number of shortest paths from root to node
      order         = BFS visitation order
    """
    level = {root: 0}
    parents = defaultdict(list)
    sigma = defaultdict(float)
    sigma[root] = 1.0
    order = []

    q = deque([root])

    while q:
        v = q.popleft()
        order.append(v)
        next_level = level[v] + 1

        for nbr in sorted(graph.get(v, [])):
            if nbr not in level:
                level[nbr] = next_level
                q.append(nbr)
                parents[nbr].append(v)
                sigma[nbr] = sigma[v]
            elif level[nbr] == next_level:
                parents[nbr].append(v)
                sigma[nbr] += sigma[v]

    return level, parents, sigma, order


def credit_from_source(root, graph):
    """
    Contribution to edge betweenness from one BFS root.
    """
    level, parents, sigma, order = bfs_layers(root, graph)

    node_credit = {node: 1.0 for node in level}
    edge_credit = defaultdict(float)

    for node in sorted(order, key=lambda x: level[x], reverse=True):
        if node == root:
            continue
        if node not in parents:
            continue

        parent_sum = sum(sigma[p] for p in parents[node])
        if parent_sum == 0:
            continue

        for p in parents[node]:
            share = sigma[p] / sigma[node]
            edge_share = node_credit[node] * share
            edge = tuple(sorted((p, node)))
            edge_credit[edge] += edge_share
            node_credit[p] = node_credit.get(p, 1.0) + edge_share

    return edge_credit


def compute_betweenness(graph):
    """
    Undirected edge betweenness for the current graph.
    Final values are divided by 2 because every shortest path is counted twice.
    """
    total = defaultdict(float)
    nodes = sorted(graph.keys())

    for root in nodes:
        partial = credit_from_source(root, graph)
        for edge, val in partial.items():
            total[edge] += val

    for edge in list(total.keys()):
        total[edge] /= 2.0

    return total


def write_betweenness(betweenness, output_path):
    items = sorted(
        betweenness.items(),
        key=lambda x: (-x[1], x[0][0], x[0][1])
    )

    with open(output_path, "w") as f:
        for (u, v), score in items:
            f.write(f"('{u}', '{v}'), {round(score, 5)}\n")


# Community detection helpers
def copy_graph(graph):
    return {u: set(nbrs) for u, nbrs in graph.items()}


def edge_count(graph):
    return sum(len(nbrs) for nbrs in graph.values()) // 2


def remove_highest_edges(graph, betweenness):
    """
    Remove ALL edges tied for the maximum betweenness.
    This satisfies the assignment hint about equal highest values.
    """
    if not betweenness:
        return []

    max_score = max(betweenness.values())
    to_remove = [e for e, s in betweenness.items() if abs(s - max_score) <= EPS]

    for u, v in to_remove:
        if v in graph.get(u, set()):
            graph[u].remove(v)
        if u in graph.get(v, set()):
            graph[v].remove(u)

    return to_remove


def connected_components(graph):
    """
    Return a list of connected components.
    Singleton nodes are valid communities.
    """
    visited = set()
    comps = []

    for start in sorted(graph.keys()):
        if start in visited:
            continue

        comp = set()
        stack = [start]

        while stack:
            node = stack.pop()
            if node in visited:
                continue
            visited.add(node)
            comp.add(node)

            for nbr in graph.get(node, []):
                if nbr not in visited:
                    stack.append(nbr)

        comps.append(comp)

    return comps


def modularity_score(communities, current_graph, original_degrees, m):
    """
    hint:
    - m, ki, kj are from the ORIGINAL graph
    - Aij is from the CURRENT graph
    - singleton {x}: contribution = -kx*kx/m
    - for larger community: sum over unordered pairs i<j of
         2 * (Aij - ki*kj/(2m))
    - final Q = total / (2m)
    """
    if m == 0:
        return 0.0

    total = 0.0
    two_m = 2.0 * m

    for comp in communities:
        nodes = sorted(comp)

        if len(nodes) == 1:
            x = nodes[0]
            total += -(original_degrees[x] * original_degrees[x]) / m
            continue

        for u, v in combinations(nodes, 2):
            a_uv = 1.0 if v in current_graph.get(u, set()) else 0.0
            total += 2.0 * (a_uv - (original_degrees[u] * original_degrees[v]) / two_m)

    return total / two_m


def sort_communities_for_output(communities):
    """
    Sort by:
      1. community size ascending
      2. first user_id lexicographically
    """
    normalized = [sorted(list(c)) for c in communities]
    normalized.sort(key=lambda c: (len(c), c[0]))
    return normalized


def write_communities(communities, output_path):
    with open(output_path, "w") as f:
        for comm in communities:
            f.write(str(comm)[1:-1] + "\n")

# Main
def main():
    start = time.time()

    threshold = int(sys.argv[1])
    input_path = sys.argv[2]
    betweenness_output_path = sys.argv[3]
    community_output_path = sys.argv[4]

    sc = SparkContext.getOrCreate()
    sc.setLogLevel("ERROR")

    original_graph = build_graph(sc, input_path, threshold)

    # original degrees and m
    original_degrees = {u: len(nbrs) for u, nbrs in original_graph.items()}
    m = edge_count(original_graph)

    # 4.3.1 betweenness on original graph
    original_betweenness = compute_betweenness(original_graph)
    write_betweenness(original_betweenness, betweenness_output_path)

    # 4.3.2 Girvan-Newman iterations
    current_graph = copy_graph(original_graph)

    best_partition = connected_components(current_graph)
    best_q = modularity_score(best_partition, current_graph, original_degrees, m)

    while True:
        bw = compute_betweenness(current_graph)
        if not bw:
            break

        remove_highest_edges(current_graph, bw)

        partition = connected_components(current_graph)
        q = modularity_score(partition, current_graph, original_degrees, m)

        if q > best_q + 1e-10:
            best_q = q
            best_partition = partition

        if edge_count(current_graph) == 0:
            break

    best_partition = sort_communities_for_output(best_partition)
    write_communities(best_partition, community_output_path)

    sc.stop()


if __name__ == "__main__":
    main()