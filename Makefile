CXX = g++
CXXFLAGS = -std=c++17 -Wall -O2
LDFLAGS = -lprotobuf -lzmq -lpthread

all: client server

client: client.o boson.message.pb.o
	$(CXX) $(CXXFLAGS) -o client client.o boson.message.pb.o $(LDFLAGS)

server: server.o boson.message.pb.o
	$(CXX) $(CXXFLAGS) -o server server.o boson.message.pb.o $(LDFLAGS)

clean:
	rm -f client server *.o
