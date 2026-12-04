#include <set>
#include <unordered_map>
#define merge_long_long(s, d) (((unsigned long long)s<<32)|d)

class MwpNode {
public:
    unsigned int node_ID;
    unsigned int state;
    bool dirty; 
    unsigned int lower_timestamp;
    unsigned int upper_timestamp;
};


struct MwpEdge {
    MwpNode* source;
    MwpNode* destination;
    unsigned int timestamp;
    unsigned int label; 
};

class rooted_digraph {
public:
    MwpNode* root;
    std::unordered_map<unsigned long long, std::vector<MwpEdge*>> adjacency_list;

    rooted_digraph() : root(nullptr) {}

    rooted_digraph(MwpNode* root_node) : root(root_node) {}

    void add_edge(MwpNode* from, MwpNode* to, unsigned int label, unsigned int timestamp) {
        struct MwpEdge* edge = new MwpEdge{from, to, timestamp, label};
        adjacency_list[merge_long_long(from->node_ID, from->state)].push_back(edge);
    }

    void set_root(unsigned int root_ID, unsigned int timestamp, unsigned int state, unsigned int window_size) {
        root = new MwpNode();
        root->node_ID = root_ID;
        root->state = state;
        root->dirty = false;
        add_root_window(timestamp, window_size);
    }

    void add_root_window(unsigned int timestamp, unsigned int window_size) {
        const unsigned long long window_end =
            static_cast<unsigned long long>(timestamp) + window_size;
        root->lower_timestamp = timestamp;
        root->upper_timestamp = window_end;
    }

    MwpNode* get_root() {
        return root;
    }

    MwpNode* get_node(unsigned int node_ID, unsigned int state) {

        if (root->node_ID == node_ID && root->state == state) {
            return root;
        }
        
        for (const auto& [edge_key, edges] : adjacency_list) {
            for (const auto& edge : edges) {
                if (edge->source->node_ID == node_ID && edge->source->state == state) {
                    return edge->source;
                }
                if (edge->destination->node_ID == node_ID && edge->destination->state == state) {
                    return edge->destination;
                }
            }
        }
        return nullptr; 
    }
}; 