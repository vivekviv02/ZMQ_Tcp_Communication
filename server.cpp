#include <iostream>
#include <thread>
#include <vector>
#include <chrono>
#include <queue>
#include <condition_variable>
#include <mutex>
#include "ZmqSocket.h"
#include <zmq.hpp>
#include "boson.message.pb.h"
using namespace std;

struct Job {
    string type;       // "Get" or "Set"
    Get_Set msg;       // protobuf message
    zmq::socket_t *socket; // socket to reply on
    zmq::message_t identity; 
};

// Thread-safe job queue
queue<Job> jobQueue;
mutex queueMutex;
condition_variable cv;

// ------------------- Handle Thread -------------------
void handleMsg(zmq::socket_t &socket) {
    while (true) {
        std::vector<zmq::message_t> frames;

        // Receive all parts of the message
        while (true) {
            zmq::message_t part;
            if (!socket.recv(part, zmq::recv_flags::none))
                break;

            bool more = part.more();
            frames.push_back(std::move(part));
            if (!more) break;
        }

        if (frames.empty()) continue;

        cout << "[DEBUG] Received " << frames.size() << " frame(s)" << endl;

        zmq::message_t identity;
        zmq::message_t payload;

        if (frames.size() == 2) {
            // DEALER → ROUTER (identity + payload)
            identity = std::move(frames[0]);
            payload  = std::move(frames[1]);
        } 
        else if (frames.size() == 3) {
            // REQ → ROUTER (identity + delimiter + payload)
            identity = std::move(frames[0]);
            payload  = std::move(frames[2]); 
        } 
        else {
            cerr << "[WARN] Unexpected frame count: " << frames.size() << endl;
            continue;
        }

        // Debug print payload
        std::string data(static_cast<char*>(payload.data()), payload.size());
        cout << "[DEBUG] Payload size: " << payload.size() << endl;
        cout << "[DEBUG] Payload hex: ";
        for (unsigned char c : data) printf("%02X ", c);
        cout << endl;

        // Parse protobuf
        Get_Set msg;
        if (!msg.ParseFromArray(payload.data(), payload.size())) {
            cerr << "[ERROR] Failed to parse incoming message" << endl;
            continue;
        }

        cout << "[INFO] Parsed request:\n" << msg.DebugString() << endl;

        // Determine message type
        string type;
        if (msg.has_get_hal_api_version() || msg.has_get_rf_data() ||
            msg.has_get_attenutation_data() || msg.has_get_admin_state_data()) {
            type = "Get";
        } else if (msg.has_set_hal_api_version() || msg.has_set_rf_data() ||
                   msg.has_set_attenutation_data() || msg.has_set_admin_state_data()) {
            type = "Set";
        } else {
            cerr << "[WARN] Unknown message type received!" << endl;
            continue;
        }

        // Push job into queue
        {
            lock_guard<mutex> lock(queueMutex);
            jobQueue.push({type, msg, &socket, std::move(identity)});
        }
        cv.notify_one();
    }
}

void GetResponse() {
    while (true) {
        Job job;
        {
            std::unique_lock<std::mutex> lock(queueMutex);
            cv.wait(lock, [] { return !jobQueue.empty(); });
            job = std::move(jobQueue.front());
            jobQueue.pop();
        }

        if (job.type != "Get") continue;

        cout << "[INFO] Processing GET request" << endl;

        // Build response (dummy example)
        Get_Set response;
        auto* resp = response.mutable_get_hal_api_version_response();
        resp->set_version(123);

        // Serialize
        std::string serialized;
        response.SerializeToString(&serialized);

        // ROUTER reply must be: [identity][empty][payload]
        job.socket->send(job.identity, zmq::send_flags::sndmore);
        job.socket->send(zmq::message_t(), zmq::send_flags::sndmore);  // empty delimiter
        job.socket->send(zmq::buffer(serialized), zmq::send_flags::none);
    }
}

void SetResponse() {
    while (true) {
        Job job;
        {
            std::unique_lock<std::mutex> lock(queueMutex);
            cv.wait(lock, [] { return !jobQueue.empty(); });
            job = std::move(jobQueue.front());
            jobQueue.pop();
        }

        if (job.type != "Set") continue;

        cout << "[INFO] Processing SET request" << endl;

        // Example: confirmation response
        Get_Set response;
        response.mutable_set_hal_api_version()->set_version(1);

        // Serialize
        std::string serialized;
        response.SerializeToString(&serialized);

        // ROUTER reply must be: [identity][empty][payload]
        job.socket->send(job.identity, zmq::send_flags::sndmore);
        job.socket->send(zmq::message_t(), zmq::send_flags::sndmore);  // empty delimiter
        job.socket->send(zmq::buffer(serialized), zmq::send_flags::none);
    }
}

int main(){
    cout << "Starting server..." << endl;
    zmq::context_t ctx(1);
    zmq::socket_t socket(ctx, zmq::socket_type::router);
    socket.bind(ROUTER_ENDPOINT);
    
    thread t1(handleMsg, std::ref(socket)); // Handle incoming messages
    thread t2(GetResponse); //-> handleMsg must send the data to GetResponse for further processing.
    thread t3(SetResponse); //-> handleMsg must send the data to SetResponse for further processing.

    t1.join();
    t2.join();
    t3.join();
    
    return 0;
}