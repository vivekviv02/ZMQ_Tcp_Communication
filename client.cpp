#include <iostream>
#include <thread>
#include <vector>
#include <chrono>
#include "ZmqSocket.h"
#include "boson.message.pb.h"
#include <zmq.hpp>
using namespace std;
using namespace std::chrono_literals;

using MessageBuilder = function<void(Get_Set&, const string&)>;
zmq::context_t context(1);
zmq::socket_t socket(context, ZMQ_DEALER);
zmq::socket_t sub(context, zmq::socket_type::sub);

void consoleListen() {
    unordered_map<string, MessageBuilder> message_map = {
        {"GetHalApiVersion", [](Get_Set &msg, const string &) {
            msg.mutable_get_hal_api_version();  // no fields to set
        }},
        {"GetRfData", [](Get_Set &msg, const string &) {
            msg.mutable_get_rf_data();          // no args needed
        }},
        {"GetAttenuationData", [](Get_Set &msg, const string &) {
            msg.mutable_get_attenutation_data();
        }},
        {"GetAdminState", [](Get_Set &msg, const string &) {
            msg.mutable_get_admin_state_data();
        }},

        // -------- SET commands (with args) --------
        {"SetHalApiVersion", [](Get_Set &msg, const string &arg) {
            msg.mutable_set_hal_api_version()->set_version(std::stoi(arg));
        }},
        {"SetRfData", [](Get_Set &msg, const string &arg) {
            msg.mutable_set_rf_data()->set_rf_value(stoi(arg));
        }},
        {"SetAttenuationData", [](Get_Set &msg, const string &arg) {
            msg.mutable_set_attenutation_data()->set_attenuation(stoi(arg));
        }},
        {"SetAdminState", [](Get_Set &msg, const string &arg) {
            msg.mutable_set_admin_state_data()->set_state(stoi(arg));
        }},
    };

    cout << "Enter a command (example: GetRfData OR SetHalApiVersion 2.0.0):\n";
    string line;

    while (true) {
        getline(cin, line);
        if (line.empty()) continue;

        // Split input into command and optional arg
        string cmd, arg;
        size_t pos = line.find(' ');
        if (pos != string::npos) {
            cmd = line.substr(0, pos);
            arg = line.substr(pos + 1);
        } else {
            cmd = line;
            arg = "";
        }

        Get_Set msg;

        // Find handler
        auto it = message_map.find(cmd);
        if (it == message_map.end()) {
            cerr << "[WARN] Unknown command: " << cmd << endl;
            continue;
        }

        // For "Get" ensure no extra arg
        if (cmd.rfind("Get", 0) == 0 && !arg.empty()) {
            cerr << "[WARN] Get commands don't take arguments: " << cmd << endl;
            continue;
        }

        // Build protobuf message
        it->second(msg, arg);

        // Serialize
        string serialized;
        if (!msg.SerializeToString(&serialized)) {
            cerr << "[ERROR] Serialization failed!" << endl;
            continue;
        }

        // Send via ZMQ
        zmq::message_t zmq_msg(serialized.size());
        memcpy(zmq_msg.data(), serialized.data(), serialized.size());
        socket.send(zmq_msg, zmq::send_flags::none);

        cout << "[INFO] Sent: " << cmd << (arg.empty() ? "" : " " + arg) << endl;

        zmq::message_t reply;
        socket.recv(reply, zmq::recv_flags::none);

        // Parse response
        Get_Set response;
        if (!response.ParseFromArray(reply.data(), reply.size())) {
            cerr << "[ERROR] Failed to parse response!" << endl;
            continue;
        }   

        cout << "[INFO] Received response:\n" << response.DebugString() << endl;
    }
}

void checkRfData(){
    cout << "Monitoring RF Data";
    while(1){
        Get_Set msg;
        msg.mutable_get_hal_api_version();

        // Serialize
        string serialized;
        if (!msg.SerializeToString(&serialized)) {
            cerr << "[ERROR] Serialization failed!" << endl;
            continue;
        }

        cout << "[DEBUG] Serialized size: " << serialized.size() << endl;
        cout << "[DEBUG] Hex dump: ";
        for (unsigned char c : serialized) printf("%02X ", c);
        cout << endl;
        
        zmq::message_t zmq_msg(serialized.size());
        memcpy(zmq_msg.data(), serialized.data(), serialized.size());
        socket.send(zmq_msg, zmq::send_flags::none);
        cout << "[INFO] Sent: CheckRFData" << endl;

        zmq::message_t reply;
        socket.recv(reply, zmq::recv_flags::none);

        // Parse response
        Get_Set response;
        if (!response.ParseFromArray(reply.data(), reply.size())) {
            cerr << "[ERROR] Failed to parse response!" << endl;
            continue;
        }   

        cout << "[INFO] Received response:\n" << response.DebugString() << endl;

        std::this_thread::sleep_for(20ms);
    }
}

void checkStatus(){
    while(1){
        Get_Set msg;
        msg.mutable_get_rf_data();

        string serialized;
        if (!msg.SerializeToString(&serialized)) {
            cerr << "[ERROR] Serialization failed!" << endl;
            continue;
        }
        
        zmq::message_t zmq_msg(serialized.size());
        memcpy(zmq_msg.data(), serialized.data(), serialized.size());
        socket.send(zmq_msg, zmq::send_flags::none);
        cout << "[INFO] Sent: CheckStatus" << endl; 

        zmq::message_t reply;
        socket.recv(reply, zmq::recv_flags::none);

        // Parse response
        Get_Set response;
        if (!response.ParseFromArray(reply.data(), reply.size())) {
            cerr << "[ERROR] Failed to parse response!" << endl;
            continue;
        }   

        cout << "[INFO] Received response:\n" << response.DebugString() << endl;

        std::this_thread::sleep_for(1s);
    }
}

void receiveBroadcastAsync(zmq::socket_t& sub) {
    zmq::pollitem_t items[] = {
        { static_cast<void*>(sub), 0, ZMQ_POLLIN, 0 }
    };

    while (true) {
        zmq::poll(items, 1, std::chrono::milliseconds(100));

        if (items[0].revents & ZMQ_POLLIN) {
            zmq::message_t broadcast;
            if (sub.recv(broadcast, zmq::recv_flags::none)) {
                std::string data(static_cast<char*>(broadcast.data()), broadcast.size());

                Get_Set msg;
                if (msg.ParseFromString(data)) {
                    std::cout << "[BROADCAST] Received update:\n"
                              << msg.DebugString() << std::endl;
                } else {
                    std::cout << "[BROADCAST] Raw: " << data << std::endl;
                }
            }
        }
    }
}

int main(){
    cout << "Starting main thread";
    socket.connect(DEALER_ENDPOINT);

    sub.connect(SUB_ENDPOINT);
    sub.set(zmq::sockopt::subscribe, "");

    thread t1(consoleListen);
    thread t2(checkRfData);
    thread t3(checkStatus);
    thread t4(receiveBroadcastAsync, std::ref(sub));

    t1.join();
    t2.join();
    t3.join();
    t4.join();

    return 0;
}