#ifndef ZMQSOCKET_H
#define ZMQSOCKET_H

// Common endpoint names for ZMQ sockets
// Clients (DEALER) will connect to DEALER_ENDPOINT
// Server (ROUTER) will bind to ROUTER_ENDPOINT

#define ROUTER_ENDPOINT "tcp://*:5555"
#define DEALER_ENDPOINT "tcp://localhost:5555"

#define PUB_ENDPOINT    "tcp://*:6000"
#define SUB_ENDPOINT    "tcp://localhost:6000"

#endif // ZMQSOCKET_H