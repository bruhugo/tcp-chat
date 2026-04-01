#include <sys/un.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <arpa/inet.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <sys/select.h>

#include <thread>              
#include <vector>
#include <unordered_map>
#include <queue>
#include <functional>
#include <atomic>
#include <future>
#include <iostream>
#include <algorithm>
#include <stdexcept>
#include <sstream>
#include <atomic>

#include "threadpool.hpp"

#define MAX_STORED_MESSAGES 20



using Commands = std::vector<std::string>;
using Handler = std::function<void(const Commands&, int)>;
using ErrorHandler = std::function<void(const Commands&, int, const std::runtime_error&)>;

bool isSpace(const char c){
    return c == ' ' || c == '\n' || c == '\t';
}

enum ServerState {
    START, LISTEN, STOP
};

class Server {

public:

    Server(int p, size_t mt = 10): 
    threadPool(mt), 
    port{p}   {
        FD_ZERO(&fds);
    }

    ~Server(){
        if (serverSocket != 0){
            close(serverSocket);
        }


        for (int fd = 0; fd < highestFd; ++fd){
            if (FD_ISSET(fd, &fds)){
                close(fd);
            }
        }
    }

    // Blocking function that makes the server listen
    // to requests
    void start(){
        std::cout << "Server is starting..." << std::endl;
        
        serverSocket = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        if (serverSocket == -1){
            perror("opening socket");
            return;
        }
        
        sockaddr_in addr;

        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(port);
        addr.sin_family = AF_INET;

        if(bind(serverSocket, (sockaddr*)&addr, sizeof(addr)) == -1){
            perror("listening to socket");
            close(serverSocket);
            return;
        }

        if (listen(serverSocket, 10) == -1){
            perror("listening");
            close(serverSocket);
            return;
        }

        std::cout << "Server is listening" << std::endl;

        acceptThread = std::thread([this]{acceptWorker();});
        
        for (;;){
            if (highestFd == 0) continue;

            fd_set readSet;
            int highest;
            {
                std::lock_guard lk(mu);
                readSet = fds;
                highest = highestFd;
            }

            int ret = select(highest + 1, &readSet, nullptr, nullptr, nullptr);
            if (ret == -1){
                perror("select error");
                continue;
            }
            
            for (int fd = 0; fd <= highestFd; fd++){
                {
                    std::lock_guard lk(mu);
                    if (!FD_ISSET(fd, &readSet))
                        continue;
                }
                
                char buff[2048];
                ssize_t received = recv(fd, buff, sizeof(buff), 0);

                if (received == -1){
                    perror("receiving data");
                    continue;
                }else if (received == 0){
                    close(fd);
                    FD_CLR(fd, &fds);
                    std::cout << "Connectino closed" << std::endl;
                    continue;
                }
                
                std::string d(buff, received);
                threadPool.submit([d, fd, this]{
                    handleRequest(d, fd);
                });
            }
        } 
    }

    void setRoute(const std::string& path, Handler handler){
        if (handlers.find(path) != handlers.end()){
            throw std::runtime_error("Path " + path + " already defined");
        }

        handlers[path] = handler;
    }

    void setErrorHandler(ErrorHandler eh){
        if (errorHandlerDefined) throw std::runtime_error("Error handler already defined.");
        errorHandlerDefined = true;
        errorHandler = eh;
    }

    void setDefaultHandler(Handler handler){
        if (defaultHandlerDefined) throw std::runtime_error("Default handler already defined.");
        defaultHandlerDefined = true;
        defaultHandler = handler;
    }

    void releaseConnection(int fd){
        if (FD_ISSET(fd, &fds));
            FD_CLR(fd, &fds);
    }

private:

    void acceptWorker(){
        for(;;){
            int connSocket = accept(serverSocket, nullptr, 0);
            if (connSocket == -1){
                perror("accepting connection");
                continue;
            }

            {
                std::lock_guard lk(mu);
                highestFd = highestFd < connSocket ? connSocket : highestFd;
                FD_SET(connSocket, &fds);
            }
        }
    }

    void handleRequest(const std::string& data, int fd){
        if (data.empty()) return;

        std::vector<std::string> commands;
        std::cout << "request handling..." << std::endl;
        auto it = data.begin();
        while (it != data.end()){
            while (it != data.end() && isSpace(*it)) ++it;
            if (it == data.end()) break;

            std::string command;
            while (it != data.end() && !isSpace(*it)){
                command += *it;
                ++it;
            }
            commands.push_back(command);
        }       

        std::cout << "command built" << std::endl;

        if (commands.size() == 0){
            std::string msg = "Please enter a command.";
            send(fd, msg.c_str(), msg.size(), 0);
            return;
        }

        std::string firstCmd = commands.front();

        try{
            if (handlers.find(firstCmd) == handlers.end()){
                if (defaultHandlerDefined){
                    defaultHandler(commands, fd);
                    return;
                }else {
                    throw std::runtime_error("Route not found.\n");
                }
            }

            handlers.at(firstCmd)(commands, fd);
        }catch(const std::runtime_error& err){
            if (!errorHandlerDefined){
                std::string msg = err.what(); msg += '\n';
                send(fd, msg.c_str(), msg.size(), 0);
                return;
            }

            errorHandler(commands, fd, err);
        }
    }
    int port;

    ThreadPool threadPool;
    std::thread acceptThread;
    std::mutex mu;

    int serverSocket = 0;
    fd_set fds;
    int highestFd = 0;

    std::unordered_map<std::string, Handler> handlers;
    
    Handler defaultHandler;
    bool defaultHandlerDefined = false;

    ErrorHandler errorHandler;
    bool errorHandlerDefined = false;
};

class User {
public:
    int fd;
    int joinedChatId = 0;
    std::string username;

    User(int f, std::string u): fd{f}, username{u}{}
};

class Message {
public:
    std::string username;
    std::string content;

    Message(const std::string& u, const std::string& c): username{u}, content{c}{}
};

class Chat {
public:
    int chatId;

    Chat(int id): chatId{id}{}
    Chat(const Chat& other){
        this->chatId = other.chatId;
        this->users = other.users;
        this->latestMessages = other.latestMessages;
    }

    void sendMessage(const std::string& content, const User& user){
        Message m(user.username, content);
        
        {
            std::lock_guard lk(mu);
            while (latestMessages.size() >= MAX_STORED_MESSAGES)
                latestMessages.pop();

            latestMessages.push(m);
        }

        for (auto& u : users){
            if (u.username != user.username)
                send(u.fd, content.c_str(), content.size(), 0);
        }
    }

    void leaveChat(std::string username){
        std::vector<User> newUsers;

        std::copy_if(users.begin(), users.end(), std::back_inserter(newUsers), [&username](User u){
            return u.username != username;
        });;

        users = newUsers;
    }

    void enterChat(User& user){
        for (auto u : users){
            if (u.username == user.username)
                throw std::runtime_error("You are already in the chat.");
        }

        user.joinedChatId = chatId;
        users.push_back(user);
    }

    size_t userCount(){
        return users.size();
    }

private:
    std::mutex mu;
    std::queue<Message> latestMessages;
    std::vector<User> users;   
};

int main (void){
    Server server(8080, 20);
    std::mutex mu;
    // fd -> user object
    std::unordered_map<int, User> users;

    std::atomic<int> nextId(1);
    std::unordered_map<int, Chat> chats;

    server.setDefaultHandler([&](Commands cmds, int fd){
        std::lock_guard lk(mu);
        auto it = users.find(fd);
        if (it == users.end())
            throw std::runtime_error("Must start session first.");

        User& u = users.at(fd);

        if (u.joinedChatId == 0)
            throw std::runtime_error("Must enter a chat first");

        auto cit = chats.find(u.joinedChatId);
        if (cit == chats.end()){
            u.joinedChatId = 0;
            throw std::runtime_error("Chat no longer exists.");
        }
        Chat& c = chats.at(u.joinedChatId);
    
        std::stringstream ss;
        ss << u.username << ": ";
        for (std::string& s : cmds)
            ss << s << " ";
        ss << std::endl;

        c.sendMessage(ss.str(), u);
    });

    // /echo <something>
    // sends back the first parameter
    server.setRoute("/echo", [](Commands cmds, int fd){
        if (cmds.size() > 1){
            std::string msg = cmds.at(1) + '\n';
            send(fd, msg.c_str(), msg.size(), 0);
        }
    });

    // /ping 
    // responds with a message "pong" for healt check
    server.setRoute("/ping", [](Commands cmds, int fd){
        std::string msg = "pong\n";
        send(fd, msg.c_str(), msg.size(), 0);
    });

    // /start <username>
    // start user session. error if username not available
    server.setRoute("/start", [&](Commands cmds, int fd){
        if (cmds.size() > 2)
            throw std::runtime_error("Invalid command provided.");

        std::string username = cmds.at(1);
        {
            std::lock_guard lk(mu);
            for (auto& u : users){
                if (u.second.username == username)
                    throw std::runtime_error("Username already in use.");
            }
            users.emplace(fd, User(fd, username));
        }
        
        std::string msg = "Session initiated.\n";
        send(fd, msg.c_str(), msg.size(), 0);
    });

    // /me 
    // gets the session user
    server.setRoute("/me", [&](Commands cmds, int fd){
        std::string username;
        {
            std::lock_guard lk(mu);
            auto it = users.find(fd);
            if (it == users.end())
                username = "None\n";
            else 
                username = (*it).second.username + "\n";
        }

        send(fd, username.c_str(), username.size(), 0);
    });

    // /list
    // listss the available chats
    server.setRoute("/list", [&](Commands cmds, int fd){
        std::string msg;

        {
            std::lock_guard lk(mu);
            for (auto it = chats.begin(); it != chats.end(); ++it){
                Chat c = (*it).second;
                std::stringstream ss;
                ss << "Chat: " << c.chatId << " Users: " << c.userCount() << std::endl;
                msg.append(ss.str());
            }

            if (chats.empty())
                msg = "No chats found\n";
        }

        send(fd, msg.c_str(), msg.size(), 0);
    });

    // /create
    // Creates a chat with a random id
    server.setRoute("/create", [&](Commands cmds, int fd){
        auto it = users.find(fd);
        if (it == users.end()) 
            throw std::runtime_error("You must start a session first");

        User& user = users.at(fd);
        user.joinedChatId = nextId.load();

        Chat c(nextId++);
        c.enterChat(user);

        chats.emplace(c.chatId, c);

        std::stringstream ss;
        ss << "Created chat " << c.chatId << std::endl;
        std::string msg = ss.str();

        send(fd, msg.c_str(), msg.size(), 0);
    });

    // /join <chatID>
    server.setRoute("/join", [&](Commands cmds, int fd){
        if (cmds.size() > 2)
            throw std::runtime_error("Invalid arguments");
        
        {
            std::lock_guard lk(mu);
            
            std::string chatId = cmds.at(1);
            int chatIdInt = std::atoi(chatId.c_str());

            User& user = users.at(fd);
            if (user.joinedChatId != 0){
                Chat& c = chats.at(user.joinedChatId);
                c.leaveChat(user.username); 
            }

            auto it = chats.find(chatIdInt);
            if (it == chats.end())
                throw std::runtime_error("No chats found");

            Chat& c = chats.at(chatIdInt);
            c.enterChat(user);
        }

        std::string msg = "Chat joined\n";
        send(fd, msg.c_str(), msg.size(), 0);
    });


    
    server.start();

    std::cout << "Server finished" << std::endl;
}