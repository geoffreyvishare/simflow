#include <iostream>
#include <vector>
#include <queue>
#include <string>
#include <map>
#include <cstdlib>
#include <ctime>
#include <cassert>
#include <cstdint>
#include <utility>
#include <random>
#include <chrono>

using namespace std;

/*
Purpose: Simple simulator to evaluate dataflow network performance by propagating sequence number among the connected nodes 
	- the execution path is randomly determined in run time 
	- the executing throughput and delay is also random 
	- a node will stall if dataflow buffer full 
	- throughput increases when the node with EXEC_OUT type fire 
	- Each EXEC_IN node fires a new sequence at the user-defined II, which may be constant and or random 
	- EXEC are intermediate execution node 
	- EXEC, EXEC_IN, EXEC_OUT are denoted as execution nodes. 
	- BRANCH node forward the only one input execution node to one possible output execution nodes with random probability 	
	- MERGE node pop from all source execution nodes when are source are ready but only push one sequence to the only output execution node
	- Simulator class is a network of dataflow nodes defined for some appliccation, like HEVC encoder or AI 

Dataflow node Implemenetation 
- Each node has a vector of queues for input sequences 
- Each node has a vector of pointer to one input queue of another dataflow node 
*/

#define WAIT_PERCENT		1

typedef struct {
	string			source;
	uint32_t		source_index;
	string			target;
	uint32_t		target_index;
} link_t;

typedef enum {
	FIRED, OVERMAX, WAIT, IDLE 
} status_t;

double get_random(void)
// return from 0 to 99.99
{
	static default_random_engine *generator = NULL;
	
	if (generator == NULL) 
		generator = new default_random_engine(chrono::system_clock::now().time_since_epoch().count());
	normal_distribution<double> distribution(50.0, 50.0 / 3);
	double c = distribution(*generator);
	if (c < 0)
		c = 0;
	else if (c >= 100)
		c = 99.99;
	return c;
}

class dataflow_node {
public: 
	enum NodeType {EXEC, EXEC_IN, EXEC_OUT, BRANCH, MERGE}; 
	
	string name;
	NodeType nodeType;
	
	// Input buffers for this node
	vector<queue<int>> inSeqs;
	// Max buffer size for backpressure (simple stall mechanism)
	size_t maxBufSize = 10;

	// Pointers to specific input queues of destination nodes
	vector<queue<int>*> dst_inSeqs; 
	vector<string> dst_inSeqs_name;	
	
	// For EXEC_IN generation
	int currentSeq = 0;
	int iiCounter = 0;
	int II = 1; // Initiation Interval
	
	status_t status;

	void config(string n, NodeType type) {
		name = n;
		nodeType = type; 		
	}
	
	// Returns true if a sequence was processed/output
	void sim(int &throughput_counter) {
		bool ready;

		status = IDLE;
		switch(nodeType) {
			case EXEC_IN: 
				ready = true;
				// Check if downstream has space
				for (auto q : dst_inSeqs) {
					if (q->size() >= maxBufSize) {
						status = OVERMAX;
						ready = false;
						break;
					}
				}
				if (ready) 
					status = FIRED;
				break;
			case EXEC: 
			case EXEC_OUT: 
				ready = true;
				// Check if all inputs have data
				for (const auto& q : inSeqs) {
					if (q.empty()) {
						ready = false;
						break;	
					}
				}
				// Check backpressure on output
				if (ready) {
					for (auto q : dst_inSeqs) {
						if (q->size() >= maxBufSize) {
							status = OVERMAX;
							ready = false;
							break;
						}
					}
				}
				if (ready) {
					if(nodeType == EXEC_OUT) {
						throughput_counter++;
						// cout << "Node " << name << " finished seq " << seq << endl;
					}
					status = FIRED;
				}
				break; 
			
			case BRANCH: 
				// Expects 1 input, pushes to 1 random output
				if(!inSeqs.empty() && !inSeqs[0].empty()) {
					int seq = inSeqs[0].front();
					
					// Pick random destination
					int destIdx = rand() % dst_inSeqs.size();
					
					if(dst_inSeqs[destIdx]->size() < maxBufSize) {
						inSeqs[0].pop();
						dst_inSeqs[destIdx]->push(seq);
						status = FIRED;
					}
				}
				break; 
			
			case MERGE: 
				// Expects inputs from multiple branches, but logic usually implies 
				// taking from whichever is available (OR logic) or waiting for specific control.
				// Simplified MERGE: Round Robin or First Available.
				// Let's do First Available for simplicity.
				
				for(auto& q : inSeqs) {
					if(!q.empty()) {
						// Check output space
						bool canPush = true;
						for(auto dst : dst_inSeqs) {
							if(dst->size() >= maxBufSize) canPush = false;
						}

						if(canPush) {
							int seq = q.front();
							q.pop();
							for(auto dst : dst_inSeqs) {
								dst->push(seq);
							}
							status = FIRED;
							break; // Process one token per cycle
						}
					}
				}
				break; 
		}
	}
	
	void sim_finish(void) {
		int seq;
		
		switch(nodeType) {
			case EXEC_IN: 
				for (size_t q = 0; q < dst_inSeqs.size(); q++) {
					dst_inSeqs[q]->push(currentSeq);
					cout << name << " push " << currentSeq << " to " << dst_inSeqs_name[q] << endl;
				}
				currentSeq++;
				break;
			case EXEC: 
			case EXEC_OUT: 
				// Pop from all inputs and verify synchronization
				seq = inSeqs[0].front();
				for (size_t q = 0; q < inSeqs.size(); q++) {
					assert(inSeqs[q].front() == seq); // Ensure sync
					inSeqs[q].pop();
					cout << "pop " << seq << " from " << name << "." << q << endl;
				}

				// Push to all outputs
				for (size_t q = 0; q < dst_inSeqs.size(); q++) {
					cout << "push " << seq << " to " << dst_inSeqs_name[q] << endl;
					dst_inSeqs[q]->push(seq);
				}				
				break; 
			default:
				break;
		}
	}
}; 

class dataflow_network {
	int throughput = 0;
	vector<dataflow_node*> nodes;
	map<string, dataflow_node*> nodeMap;
	vector<link_t> links;
	
public: 

	~dataflow_network() {
		for(auto n : nodes) delete n;
	}

	void addNode(string name, dataflow_node::NodeType type) {
		dataflow_node *n = new dataflow_node();
		n->config(name, type);
		nodes.push_back(n);
		nodeMap[name] = n;
		if (name == "a0")
			n->II = 2;
	}

	void addLink(string srcName, string dstName) {
		dataflow_node* dst;
		int dst_size;
		link_t n;

		if(nodeMap.find(srcName) == nodeMap.end() || nodeMap.find(dstName) == nodeMap.end()) {
			cerr << "Error: Node not found during linking " << srcName << " -> " << dstName << endl;
			return;
		}

		dst = nodeMap[dstName];
		dst_size = dst->inSeqs.size();
		// Create a new input queue in the destination
		dst->inSeqs.push_back(queue<int>());
		n.source = srcName;
		n.target = dstName;
		n.target_index = dst_size;
		links.push_back(n);
	}
	
	void addLink_finish(void) {
		dataflow_node *src;
		dataflow_node *dst;
		link_t *n;
		
		for (size_t i = 0; i < links.size(); i++) {
			n = &links[i];
			src = nodeMap[n->source];
			dst = nodeMap[n->target];
			n->source_index = src->dst_inSeqs.size();
			src->dst_inSeqs.push_back(&dst->inSeqs[n->target_index]);
			src->dst_inSeqs_name.push_back(n->target + "." + to_string(n->target_index));
			cout << "src " << n->source << "." << n->source_index << " to dst " << n->target << "." << n->target_index << endl;
		}
	}

	int sim(int cycles) {
		throughput = 0;
		srand(time(NULL));
		int overMax = 0;
		int allFired = 0;
		int wait = 0;
		bool fired;

		for(int i = 0; i < cycles; i++) {
			// Randomize execution order to simulate parallel/random timing
			// or iterate sequentially. Sequential is easier for simple sim.
			for(auto n : nodes) {
				n->sim(throughput);
			}
			for (auto n : nodes) {
				if (n->status == FIRED) {
					if (get_random() < (double)WAIT_PERCENT) 
						n->status = WAIT;
					else					
						n->sim_finish();
				}
			}
			cout << "------------- fired ";
			fired = true;
			for (auto n : nodes) {
				switch (n->status) {
					case FIRED:	
						cout << "1";
						break;
					case OVERMAX:
						cout << "X";
						break;
					case WAIT:
						cout << "S";
						break;
					default: // idle
						cout << "0";
						break;
				}
				overMax += (n->status == OVERMAX);
				fired &= (n->status == FIRED);
				wait += (n->status == WAIT);
			}
			cout << endl;
			allFired += fired;
		}
		cout << "wait " << wait << " overMax " << overMax << " allFired " << allFired << endl;			
		return throughput;
	}
	
	void print(void)
	{
		for (auto n : nodes) {
			cout << n->name << " src nodes " << n->inSeqs.size() << " dst nodes " << n->dst_inSeqs.size() << endl;
			if (n->inSeqs.size()) {
				cout << "    inSeq size ";
				for (auto c : n->inSeqs) {
					cout << c.size() << " ";
				}
				cout << endl;
			}
			if (n->dst_inSeqs.size()) {
				cout << "    dst_inSeq size ";
				for (auto c : n->dst_inSeqs) {
					cout << c->size() << " ";
				}
				cout << endl;
			}
		}
	}
}; 

void test(void)
{
	dataflow_network hevcNet; 	
	
	// Define Nodes
	hevcNet.addNode("a0", dataflow_node::EXEC_IN); 
	hevcNet.addNode("a1", dataflow_node::EXEC_IN); 
	hevcNet.addNode("a2", dataflow_node::EXEC_IN); 
	hevcNet.addNode("a3", dataflow_node::EXEC_IN); 
	hevcNet.addNode("b0", dataflow_node::EXEC); 
	hevcNet.addNode("b1", dataflow_node::EXEC); 
	hevcNet.addNode("c0", dataflow_node::EXEC_OUT);	
	
	hevcNet.addLink("a0", "b0");
	hevcNet.addLink("a1", "b0");
	hevcNet.addLink("a2", "b1");
	hevcNet.addLink("a3", "b1");
	hevcNet.addLink("b0", "c0");
	hevcNet.addLink("b1", "c0");	
	hevcNet.addLink_finish();

	int cycles = 100000;
	int result = hevcNet.sim(cycles); 

	cout << "Simulation finished." << endl;
	cout << "Cycles: " << cycles << endl;
	cout << "Throughput (finished sequences): " << result << endl;
	hevcNet.print();	
}

int main() {
	test();
	return 0;
	dataflow_network hevcNet; 	
	
	// Define Nodes
	hevcNet.addNode("vin", dataflow_node::EXEC_IN); 
	hevcNet.addNode("transform_quant", dataflow_node::EXEC); 
	hevcNet.addNode("inversTransform_Dequant", dataflow_node::EXEC); 
	hevcNet.addNode("intraEst", dataflow_node::EXEC); 
	hevcNet.addNode("intraPred", dataflow_node::EXEC); 
	hevcNet.addNode("motionEst", dataflow_node::EXEC); 
	hevcNet.addNode("motionCompensate", dataflow_node::EXEC); 
	hevcNet.addNode("filter", dataflow_node::EXEC_OUT); 
	hevcNet.addNode("entropy", dataflow_node::EXEC_OUT); 

	// Define Links (Topology based on HEVC-like flow)
	// vin -> intraEst
	// vin -> motionEst
	hevcNet.addLink("vin", "intraEst");
	hevcNet.addLink("vin", "motionEst");

	// intraEst -> intraPred
	hevcNet.addLink("intraEst", "intraPred");

	// motionEst -> motionCompensate
	hevcNet.addLink("motionEst", "motionCompensate");

	// Assume a merge point or direct flow to T/Q
	// For simplicity, let's link both pred outputs to T/Q (this requires T/Q to wait for both)
	hevcNet.addLink("intraPred", "transform_quant");
	hevcNet.addLink("motionCompensate", "transform_quant");

	// T/Q -> Entropy
	hevcNet.addLink("transform_quant", "entropy");
	
	// T/Q -> InvT/Q -> Filter
	hevcNet.addLink("transform_quant", "inversTransform_Dequant");
	hevcNet.addLink("inversTransform_Dequant", "filter");
	
	hevcNet.addLink_finish();

// src vin.0 to dst intraEst.0
// src vin.1 to dst motionEst.0
// src intraEst.0 to dst intraPred.0
// src motionEst.0 to dst motionCompensate.0
// src intraPred.0 to dst transform_quant.0
// src motionCompensate.0 to dst transform_quant.1
// src transform_quant.0 to dst entropy.0
// src transform_quant.1 to dst inversTransform_Dequant.0
// src inversTransform_Dequant.0 to dst filter.0

	int cycles = 10000;
	int result = hevcNet.sim(cycles); 

	cout << "Simulation finished." << endl;
	cout << "Cycles: " << cycles << endl;
	cout << "Throughput (finished sequences): " << result << endl;

	return 0;
}
