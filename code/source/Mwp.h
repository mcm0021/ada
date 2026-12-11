#include "fsa.h"
#include "streaming_graph.h"
#include "sink.h"
#include "graph_union.h"
#include <algorithm>
#include <queue>
#include <tuple>
#include <unordered_set>
#include <mutex>
#include "ConcurrentHashMap.h"
#define merge_long_long(s, d) (((unsigned long long)s<<32)|d)

inline mutex time_set_mutex;
inline mutex sink_mutex;

class Mwp {
public: 
    FiniteStateAutomaton &aut;
    streaming_graph &g;
    Sink &sink;

    ConcurrentHashMap<unsigned long long, vector<pair<unsigned long long, rooted_digraph*>>> graph_union; 
    ConcurrentHashMap<long long, rooted_digraph*> root_digraphs;
    std::mutex graph_union_mutex;
    std::vector<rooted_digraph*> digraphs;
    std::vector<streaming_graph::expired_edge_info> total_deleted_edges;
    unsigned int window_size = 259200;
    unsigned int garbage_collection_threshold = 50000000; // percentage of edges to trigger garbage collection

    Mwp(FiniteStateAutomaton &aut, streaming_graph &g, Sink &sink)
        : aut(aut), g(g), sink(sink) {}

    void expire_forest(long long eviction_time, const std::vector<streaming_graph::expired_edge_info>& deleted_edges) {

        total_deleted_edges.insert(total_deleted_edges.end(), deleted_edges.begin(), deleted_edges.end());

        cout << "Current total_deleted_edges size: " << total_deleted_edges.size() << endl;

        if (total_deleted_edges.size() > garbage_collection_threshold) {
            cout << "Triggering dirty garbage collection at eviction_time: " << eviction_time << endl;
            dirty_garbage_collection(eviction_time, total_deleted_edges);
            total_deleted_edges.clear();
        }
    }

    void dirty_garbage_collection(
        long long eviction_time,
        const std::vector<streaming_graph::expired_edge_info>& deleted_edges) {
        std::set<std::tuple<unsigned int, unsigned int, unsigned int>> expired_edges;
        const auto has_live_tuple = [this, eviction_time](
            const streaming_graph::expired_edge_info& expired) {
            const auto source_it = g.adjacency_list.find(expired.src);
            if (source_it == g.adjacency_list.end()) {
                return false;
            }

            return std::any_of(source_it->second.begin(), source_it->second.end(),
                [&expired, eviction_time](const auto& entry) {
                    const sg_edge* current = entry.second;
                    return current->d == expired.dst &&
                        current->label == expired.label &&
                        current->timestamp >= eviction_time;
                });
        };

        for (const auto& edge : deleted_edges) {
            if (has_live_tuple(edge)) {
                continue;
            }
            expired_edges.emplace(
                static_cast<unsigned int>(edge.src),
                static_cast<unsigned int>(edge.dst),
                static_cast<unsigned int>(edge.label));
        }

        std::unordered_set<unsigned long long> graph_union_keys;
        for (rooted_digraph* digraph : digraphs) {
            MwpNode* root = digraph->get_root();
            std::unordered_set<MwpNode*> nodes{root};
            for (const auto& [_, edges] : digraph->adjacency_list) {
                for (MwpEdge* edge : edges) {
                    nodes.insert(edge->source);
                    nodes.insert(edge->destination);
                }
            }
            for (MwpNode* node : nodes) {
                graph_union_keys.insert(merge_long_long(node->node_ID, node->state));
            }

            for (auto map_it = digraph->adjacency_list.begin(); map_it != digraph->adjacency_list.end();) {
                auto& edges = map_it->second;
                for (auto edge_it = edges.begin(); edge_it != edges.end();) {
                    MwpEdge* edge = *edge_it;
                    const auto edge_key = std::make_tuple(
                        edge->source->node_ID,
                        edge->destination->node_ID,
                        edge->label);
                    const bool graph_edge_expired =
                        expired_edges.find(edge_key) != expired_edges.end();
                    if (graph_edge_expired) {
                        delete edge;
                        edge_it = edges.erase(edge_it);
                    } else {
                        ++edge_it;
                    }
                }
                if (edges.empty()) {
                    map_it = digraph->adjacency_list.erase(map_it);
                } else {
                    ++map_it;
                }
            }

            std::unordered_set<MwpNode*> reachable;
            std::queue<MwpNode*> pending;
            if (root && root->upper_timestamp >= eviction_time) {
                reachable.insert(root);
                pending.push(root);
            }
            while (!pending.empty()) {
                MwpNode* node = pending.front();
                pending.pop();
                auto outgoing = digraph->adjacency_list.find(
                    merge_long_long(node->node_ID, node->state));
                if (outgoing == digraph->adjacency_list.end()) {
                    continue;
                }
                for (MwpEdge* edge : outgoing->second) {
                    if (edge->source == node &&
                        reachable.insert(edge->destination).second) {
                        pending.push(edge->destination);
                    }
                }
            }

            for (auto map_it = digraph->adjacency_list.begin(); map_it != digraph->adjacency_list.end();) {
                auto& edges = map_it->second;
                for (auto edge_it = edges.begin(); edge_it != edges.end();) {
                    MwpEdge* edge = *edge_it;
                    if (reachable.find(edge->source) == reachable.end() ||
                        reachable.find(edge->destination) == reachable.end()) {
                        delete edge;
                        edge_it = edges.erase(edge_it);
                    } else {
                        ++edge_it;
                    }
                }
                if (edges.empty()) {
                    map_it = digraph->adjacency_list.erase(map_it);
                } else {
                    ++map_it;
                }
            }

            std::unordered_set<MwpNode*> retained{root};
            for (const auto& [_, edges] : digraph->adjacency_list) {
                for (MwpEdge* edge : edges) {
                    retained.insert(edge->source);
                    retained.insert(edge->destination);
                }
            }
            for (MwpNode* node : nodes) {
                if (node != root && retained.find(node) == retained.end()) {
                    delete node;
                }
            }
        }

        for (unsigned long long key : graph_union_keys) {
            std::lock_guard<std::mutex> lock(graph_union_mutex);
            auto result = graph_union.get(key);
            if (!result.has_value()) {
                continue;
            }
            const unsigned int node_ID = static_cast<unsigned int>(key >> 32);
            const unsigned int state = static_cast<unsigned int>(key & 0xFFFFFFFFu);
            auto& references = result.value();
            references.erase(
                std::remove_if(references.begin(), references.end(),
                    [node_ID, state](const auto& entry) {
                        return entry.second->get_node(node_ID, state) == nullptr;
                    }),
                references.end());
            graph_union.remove(key);
            if (references.empty()) {
                continue;
            }
            graph_union.insert(key, references);
        }
    }

    bool insert_edge(long long s, long long d, long long label,
                     long long timestamp) {

        // total_deleted_edges.erase(
        //     std::remove_if(total_deleted_edges.begin(), total_deleted_edges.end(),
        //         [s, d, label, timestamp](const streaming_graph::expired_edge_info& edge) {
        //             return edge.src == s && edge.dst == d && edge.label == label &&
        //                 edge.timestamp < timestamp;
        //         }),
        //     total_deleted_edges.end());

        const unsigned long matches_before = sink.total_matches;

        if (aut.getNextState(0, label) != -1 &&
            !root_digraphs.get(s).has_value()) {
            auto* nd = new rooted_digraph();
            nd->set_root(s, 0, 0, 0);
            root_digraphs.insert(s, nd);
            {
                std::lock_guard<std::mutex> lock(graph_union_mutex);
                const auto key = merge_long_long(s, 0);
                auto intermediate = graph_union.get(key);
                if (intermediate.has_value()) {
                    auto references = intermediate.value();
                    references.push_back({timestamp, nd});
                    graph_union.remove(key);
                    graph_union.insert(key, references);
                } else {
                    graph_union.insert(key, std::vector<std::pair<unsigned long long, rooted_digraph*>>{{timestamp, nd}});
                }
            }
            digraphs.push_back(nd);
        }

        vector<pair<long long, long long>> vec = aut.getStatePairsWithTransition(label); // find all the state pairs that can accept this label
        for (auto &[fst, snd] : vec) {
            unsigned int src_state = fst;
            unsigned int dst_state = snd;

            std::optional<std::vector<std::pair<unsigned long long, rooted_digraph*>>> current_digraphs;
            {
                std::lock_guard<std::mutex> lock(graph_union_mutex);
                current_digraphs = graph_union.get(merge_long_long(s, src_state));
            }
            
            if (!current_digraphs.has_value()) {
                continue;
            }

            for (auto& [_, digraph] : current_digraphs.value()) {
                if (digraph->get_node(s, src_state) == nullptr) {
                    // If the source node doesn't exist in the digraph, skip this digraph
                    continue;
                }

                // cout << "Updating digraph for edge: " << s << " -> " << d << " with label: " << label << " at time: " << timestamp << endl;
                update(digraph, s, src_state, d, dst_state, label, timestamp);
            }
        } 

        return sink.total_matches > matches_before;
    }

    void update(
        rooted_digraph* digraph,
        unsigned int s, unsigned int src_state,
        unsigned int d, unsigned int dst_state,
        unsigned int label, unsigned int timestamp) 
    {

        MwpNode* src_node = digraph->get_node(s, src_state);
        if (src_node == nullptr) {
            return;
        }
        MwpNode* dst_node = digraph->get_node(d, dst_state);
        bool already_exists = (dst_node != nullptr);

        if (!already_exists) {
            dst_node = new MwpNode();
            dst_node->node_ID = d;
            dst_node->state = dst_state;
            dst_node->dirty = false;
            dst_node->lower_timestamp = timestamp;
            dst_node->upper_timestamp = timestamp; 
        }


        time_set_mutex.lock();

        std::vector<std::pair<unsigned int, unsigned int>> src_ranges(
            src_node->time_ranges.begin(), src_node->time_ranges.end());

        bool times_changed = false;
        for (const auto& [start, end] : src_ranges) {
            unsigned int lo = std::max(start, timestamp);
            unsigned int hi = std::min(end, timestamp + window_size);

            if (lo <= hi) {
                bool merged = add_range(dst_node, lo, hi);
                times_changed = times_changed || merged;
            }
        }

        time_set_mutex.unlock();

        if (!dst_node->time_ranges.empty() && !already_exists) {
            digraph->add_edge(src_node, dst_node, label, timestamp);
            {
                std::lock_guard<std::mutex> lock(graph_union_mutex);
                const auto key = merge_long_long(d, dst_state);
                auto intermediate = graph_union.get(key);
                if (intermediate.has_value()) {
                    auto references = intermediate.value();
                    references.push_back(std::make_pair(timestamp, digraph));
                    graph_union.remove(key);
                    graph_union.insert(key, references);
                } else {
                    graph_union.insert(key, std::vector<std::pair<unsigned long long, rooted_digraph*>>{{timestamp, digraph}});
                }
            }
        }

        if (times_changed) {
    
            sink_mutex.lock();

            if (aut.isFinalState(dst_state) && d != digraph->get_root()->node_ID) {
                // cout << "Match found: " << digraph->get_root()->node_ID << " -> " << d << " at time " << timestamp << endl;
                sink.addEntry(digraph->get_root()->node_ID, d, timestamp);
            }

            sink_mutex.unlock();

            std::map<long long, long long> map = aut.getAllSuccessors(dst_state);
            for (const auto& [next_label, next_state] : map) {
                std::vector<sg_edge*> successors = g.get_all_suc_ptrs(d);
                for (sg_edge* edge : successors) {
                    if (edge->label == next_label) {
                        update(digraph, d, dst_state, edge->d, next_state, edge->label, edge->timestamp);
                    }
                }
            }
        }
    }

    private:
    bool add_range(MwpNode* node, unsigned int start, unsigned int end) {
        if (start >= end) return false;

        auto& ranges = node->time_ranges;
        auto it = ranges.upper_bound(start);

        if (it != ranges.begin()) {
            auto prev = std::prev(it);

            if (prev->second >= end) return false;
            if (prev->second >= start) {
                start = prev->first;
                it = ranges.erase(prev);
            }
        }

        while (it != ranges.end() && it->first <= end) {
            end = std::max(end, it->second);
            it = ranges.erase(it);
        }

        ranges[start] = end;
        return true;   
    }
};