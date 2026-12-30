#include <iostream>
#include <cstdlib>
#include <string>
#include <vector>
#include <deque>
#include <unordered_map>
#include <mutex>
#include <condition_variable>
#include <memory>
#include <algorithm>
#include <chrono>
#include <optional>
#include <cctype>
#include <charconv>
#include <cstdint>
#include <cstring>
#include <thread>
#include <unistd.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <bits/stdc++.h>
#include <ext/pb_ds/assoc_container.hpp>
#include <ext/pb_ds/tree_policy.hpp>
#include <cerrno>
#include <sstream>

using namespace std;
bool parse_nonneg_int(const string &s, size_t start, size_t end, size_t &out) {
    if (start >= end) return false;
    size_t val = 0;
    auto [ptr, ec] = from_chars(s.data() + start, s.data() + end, val);
    if (ec != errc{} || ptr != s.data() + end) return false;
    out = val;
    return true;
}

bool parse_int(const string &s, long long &out) {
    if (s.empty()) return false;
    long long val = 0;
    auto [ptr, ec] = from_chars(s.data(), s.data() + s.size(), val);
    if (ec != errc{} || ptr != s.data() + s.size()) return false;
    out = val;
    return true;
}

bool parse_nonneg_double(const string &s, double &out) {
    if (s.empty()) return false;
    double val = 0;
    auto [ptr, ec] = from_chars(s.data(), s.data() + s.size(), val);
    if (ec != errc{} || ptr != s.data() + s.size() || val < 0) return false;
    out = val;
    return true;
}

bool parse_double(const string &s, double &out) {
    if (s.empty()) return false;
    double val = 0;
    auto [ptr, ec] = from_chars(s.data(), s.data() + s.size(), val);
    if (ec != errc{} || ptr != s.data() + s.size() || isnan(val)) return false;
    if (val == 0.0) val = 0.0;
    out = val;
    return true;
}

bool parse_stream_id(const string &s, pair<uint64_t, uint64_t> &out) {
    size_t dash = s.find('-');
    if (dash == string::npos || dash == 0 || dash + 1 >= s.size()) return false;
    uint64_t ms = 0, seq = 0;
    auto [p1, e1] = from_chars(s.data(), s.data() + dash, ms);
    auto [p2, e2] = from_chars(s.data() + dash + 1, s.data() + s.size(), seq);
    if (e1 != errc{} || p1 != s.data() + dash || e2 != errc{} || p2 != s.data() + s.size()) return false;
    out = {ms, seq};
    return true;
}

bool parse_range_id(const string &s, bool is_end, pair<uint64_t, uint64_t> &out) {
    if (!is_end && s == "-") { out = {0, 0}; return true; }
    if (is_end && s == "+") { out = {UINT64_MAX, UINT64_MAX}; return true; }
    if (s.find('-') == string::npos) {
        if (s.empty()) return false;
        uint64_t ms = 0;
        auto [ptr, ec] = from_chars(s.data(), s.data() + s.size(), ms);
        if (ec != errc{} || ptr != s.data() + s.size()) return false;
        out = {ms, is_end ? UINT64_MAX : 0ULL};
        return true;
    }
    return parse_stream_id(s, out);
}
int parse_resp_array(string &buf, vector<string> &out, size_t *consumed_bytes = nullptr) {
    if (buf.empty()) return 0;
    if (buf[0] != '*') return -1;

    size_t crlf = buf.find("\r\n", 1);
    if (crlf == string::npos) return 0; // header not finished yet

    size_t count = 0;
    if (!parse_nonneg_int(buf, 1, crlf, count)) return -1;

    vector<string> args;
    size_t pos = crlf + 2; // move past "*<count>\r\n"

        for (size_t i = 0; i < count; ++i) {
        if (pos >= buf.size()) return 0;
        if (buf[pos] != '$') return -1;

        size_t len_end = buf.find("\r\n", pos + 1);
        if (len_end == string::npos) return 0;

        size_t len = 0;
        if (!parse_nonneg_int(buf, pos + 1, len_end, len)) return -1;

        size_t data_start = len_end + 2;
        // Check that all `len` bytes plus the trailing "\r\n" have arrived
        if (buf.size() - data_start < 2 || len > buf.size() - data_start - 2) return 0;
        if (buf[data_start + len] != '\r' || buf[data_start + len + 1] != '\n') return -1;

        args.push_back(buf.substr(data_start, len));
        pos = data_start + len + 2;
    }

    // Only remove consumed bytes once the entire command succeeded
    if (consumed_bytes) *consumed_bytes = pos;
    buf.erase(0, pos);
    out = move(args);
    return 1;
}

string to_upper(string s) {
    for (char &c : s) {
        c = static_cast<char>(toupper(static_cast<unsigned char>(c)));
    }
    return s;
}

string to_lower(string s) {
    for (char &c : s) {
        c = static_cast<char>(tolower(static_cast<unsigned char>(c)));
    }
    return s;
}

string encode_bulk_string(const string &s) {
    return "$" + to_string(s.size()) + "\r\n" + s + "\r\n";
}

string encode_integer(long long n) {
    return ":" + to_string(n) + "\r\n";
}

enum class ServerRole {
    Master,
    Replica
};
struct MasterEndpoint {
    string host;
    string port;
};

struct ServerConfig {
    string dir;
    string dbfilename;
    string appendonly = "no";
    string appenddirname = "appendonlydir";
    string appendfilename = "appendonly.aof";
    string appendfsync = "everysec";
};

ServerConfig server_config;

constexpr char master_replid[] = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
uint64_t master_repl_offset = 0;
uint64_t last_write_offset = 0;
uint64_t last_getack_write_offset = 0;
constexpr char empty_rdb[] =
    "\x52\x45\x44\x49\x53\x30\x30\x31\x31\xfa\x09\x72"
    "\x65\x64\x69\x73\x2d\x76\x65\x72\x05\x37\x2e\x32"
    "\x2e\x30\xfa\x0a\x72\x65\x64\x69\x73\x2d\x62\x69"
    "\x74\x73\xc0\x40\xfa\x05\x63\x74\x69\x6d\x65\xc2"
    "\x6d\x08\xbc\x65\xfa\x08\x75\x73\x65\x64\x2d\x6d"
    "\x65\x6d\xc2\xb0\xc4\x10\x00\xfa\x08\x61\x6f\x66"
    "\x2d\x62\x61\x73\x65\xc0\x00\xff\xf0\x6e\x3b\xfe"
    "\xc0\xff\x5a\xa2";

string server_role_name(ServerRole role) {
    switch (role) {
        case ServerRole::Master: return "master";
        case ServerRole::Replica: return "slave";
    }
    throw logic_error("Invalid server role");
}

struct Entry {
    string value;
    optional<chrono::steady_clock::time_point> expires_at;
};

struct Waiter {
    condition_variable cv;
    optional<string> value;
};

struct StreamEntry {
    pair<uint64_t, uint64_t> id;
    vector<pair<string, string>> fields;
};

string encode_stream_entry(const StreamEntry &e) {
    string out = "*2\r\n" + encode_bulk_string(to_string(e.id.first) + "-" + to_string(e.id.second));
    out += "*" + to_string(e.fields.size() * 2) + "\r\n";
    for (const auto &[k, v] : e.fields) {
        out += encode_bulk_string(k) + encode_bulk_string(v);
    }
    return out;
}

using OrderedZSet = __gnu_pbds::tree<
    pair<double, string>,
    __gnu_pbds::null_type,
    less<pair<double, string>>,
    __gnu_pbds::rb_tree_tag,
    __gnu_pbds::tree_order_statistics_node_update>;

struct ZSet {
    unordered_map<string, double> scores;
    OrderedZSet ordered;

    long long add(const string &member, double score) {
        auto it = scores.find(member);
        if (it != scores.end()) {
            if (it->second != score) {
                ordered.erase({it->second, member});
                it->second = score;
                ordered.insert({score, member});
            }
            return 0;
        }
        scores.emplace(member, score);
        ordered.insert({score, member});
        return 1;
    }

    long long remove(const string &member) {
        auto it = scores.find(member);
        if (it == scores.end()) return 0;
        ordered.erase({it->second, member});
        scores.erase(it);
        return 1;
    }
};

unordered_map<string, Entry> store;
unordered_map<string, deque<string>> lists;
unordered_map<string, vector<StreamEntry>> streams;
unordered_map<string, ZSet> zsets;
unordered_map<string, deque<shared_ptr<Waiter>>> waiters;
unordered_map<string, uint64_t> key_versions;
mutex store_mutex;
condition_variable stream_cv;
struct ReplicaInfo {
    int fd;
    uint64_t ack_offset = 0;
};

mutex replicas_mutex;
condition_variable wait_cv;
mutex propagation_mutex;
mutex aof_mutex;
int aof_fd = -1;
vector<ReplicaInfo> replicas;
struct ClientConn {
    int fd;
    mutex write_mutex;
    bool closed = false;
    explicit ClientConn(int fd) : fd(fd) {}
};

bool send_all(int fd, const string &data);

bool send_to_client(const shared_ptr<ClientConn> &conn, const string &data) {
    lock_guard<mutex> lock(conn->write_mutex);
    if (conn->closed) return false;
    return send_all(conn->fd, data);
}

mutex pubsub_mutex;
unordered_map<string, unordered_set<shared_ptr<ClientConn>>> channel_subscribers;
const set<string> allowed_in_pubsub = {
    "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT", "RESET"
};

size_t subscribe_channel(const shared_ptr<ClientConn> &conn,
                         const string &channel,
                         unordered_set<string> &client_channels) {
    {
        lock_guard<mutex> lock(pubsub_mutex);
        channel_subscribers[channel].insert(conn);
    }
    client_channels.insert(channel);
    return client_channels.size();
}

size_t unsubscribe_channel(const shared_ptr<ClientConn> &conn,
                           const string &channel,
                           unordered_set<string> &client_channels) {
    if (client_channels.erase(channel) > 0) {
        lock_guard<mutex> lock(pubsub_mutex);
        auto it = channel_subscribers.find(channel);
        if (it != channel_subscribers.end()) {
            it->second.erase(conn);
            if (it->second.empty()) {
                channel_subscribers.erase(it);
            }
        }
    }
    return client_channels.size();
}

void unsubscribe_all(const shared_ptr<ClientConn> &conn,
                     unordered_set<string> &client_channels) {
    if (client_channels.empty()) return;
    lock_guard<mutex> lock(pubsub_mutex);
    for (const auto &channel : client_channels) {
        auto it = channel_subscribers.find(channel);
        if (it == channel_subscribers.end()) continue;
        it->second.erase(conn);
        if (it->second.empty()) {
            channel_subscribers.erase(it);
        }
    }
    client_channels.clear();
}

long long publish_message(const string &channel, const string &message) {
    vector<shared_ptr<ClientConn>> targets;
    {
        lock_guard<mutex> lock(pubsub_mutex);
        auto it = channel_subscribers.find(channel);
        if (it == channel_subscribers.end()) return 0;
        targets.assign(it->second.begin(), it->second.end());
    }
    const string payload = "*3\r\n" +
                           encode_bulk_string("message") +
                           encode_bulk_string(channel) +
                           encode_bulk_string(message);
    long long delivered = 0;
    for (const auto &conn : targets) {
        if (send_to_client(conn, payload)) {
            ++delivered;
        }
    }
    return delivered;
}

void unregister_replica(int fd);

void close_client(const shared_ptr<ClientConn> &conn,
                  unordered_set<string> &client_channels) {
    unsubscribe_all(conn, client_channels);
    {
        lock_guard<mutex> lock(conn->write_mutex);
        conn->closed = true;
    }
    unregister_replica(conn->fd);
    close(conn->fd);
}

uint64_t current_repl_offset() {
    lock_guard<mutex> lock(replicas_mutex);
    return master_repl_offset;
}

uint64_t key_version(const string &key) {
    auto it = key_versions.find(key);
    return it != key_versions.end() ? it->second : 0;
}

unordered_map<string, Entry>::iterator find_live(const string &key) {
    auto it = store.find(key);
    if (it != store.end() && it->second.expires_at &&
        chrono::steady_clock::now() >= *it->second.expires_at) {
        store.erase(it);
        ++key_versions[key];
        return store.end();
    }
    return it;
}

bool read_byte(const vector<uint8_t> &buf, size_t &pos, uint8_t &out) {
    if (pos >= buf.size()) return false;
    out = buf[pos++];
    return true;
}

bool read_u16_le(const vector<uint8_t> &buf, size_t &pos, uint16_t &out) {
    if (buf.size() - pos < 2) return false;
    out = static_cast<uint16_t>(buf[pos]) |
          (static_cast<uint16_t>(buf[pos + 1]) << 8);
    pos += 2;
    return true;
}

bool read_u32_le(const vector<uint8_t> &buf, size_t &pos, uint32_t &out) {
    if (buf.size() - pos < 4) return false;
    out = 0;
    for (int i = 0; i < 4; ++i) {
        out |= static_cast<uint32_t>(buf[pos + i]) << (8 * i);
    }
    pos += 4;
    return true;
}

bool read_u64_le(const vector<uint8_t> &buf, size_t &pos, uint64_t &out) {
    if (buf.size() - pos < 8) return false;
    out = 0;
    for (int i = 0; i < 8; ++i) {
        out |= static_cast<uint64_t>(buf[pos + i]) << (8 * i);
    }
    pos += 8;
    return true;
}

bool read_rdb_length(const vector<uint8_t> &buf, size_t &pos, uint64_t &len, bool &is_encoded) {
    uint8_t first = 0;
    if (!read_byte(buf, pos, first)) return false;

    uint8_t tag = first >> 6;
    is_encoded = false;
    if (tag == 0b00) {
        len = first & 0x3F;
    } else if (tag == 0b01) {
        uint8_t second = 0;
        if (!read_byte(buf, pos, second)) return false;
        len = (static_cast<uint64_t>(first & 0x3F) << 8) | second;
    } else if (tag == 0b10) {
        if (buf.size() - pos < 4) return false;
        len = (static_cast<uint64_t>(buf[pos]) << 24) |
              (static_cast<uint64_t>(buf[pos + 1]) << 16) |
              (static_cast<uint64_t>(buf[pos + 2]) << 8) |
              static_cast<uint64_t>(buf[pos + 3]);
        pos += 4;
    } else {
        is_encoded = true;
        len = first & 0x3F;
    }
    return true;
}

bool read_rdb_string(const vector<uint8_t> &buf, size_t &pos, string &out) {
    uint64_t len = 0;
    bool is_encoded = false;
    if (!read_rdb_length(buf, pos, len, is_encoded)) return false;

    if (!is_encoded) {
        if (buf.size() - pos < len) return false;
        out.assign(reinterpret_cast<const char *>(buf.data() + pos), len);
        pos += static_cast<size_t>(len);
        return true;
    }

    if (len == 0) {
        uint8_t val = 0;
        if (!read_byte(buf, pos, val)) return false;
        out = to_string(static_cast<int8_t>(val));
        return true;
    } else if (len == 1) {
        uint16_t val = 0;
        if (!read_u16_le(buf, pos, val)) return false;
        out = to_string(static_cast<int16_t>(val));
        return true;
    } else if (len == 2) {
        uint32_t val = 0;
        if (!read_u32_le(buf, pos, val)) return false;
        out = to_string(static_cast<int32_t>(val));
        return true;
    }
    return false;
}

void load_rdb_file(const string &dir, const string &dbfilename) {
    if (dbfilename.empty()) return;

    filesystem::path rdb_path = dir.empty()
        ? filesystem::path(dbfilename)
        : (filesystem::path(dir) / dbfilename);
    ifstream file(rdb_path, ios::binary);
    if (!file) return;

    vector<uint8_t> buf(
        (istreambuf_iterator<char>(file)),
        istreambuf_iterator<char>()
    );
    if (buf.size() < 9 || memcmp(buf.data(), "REDIS", 5) != 0) {
        cerr << "Invalid RDB header: " << rdb_path << "\n";
        return;
    }

    size_t pos = 9;
    uint8_t opcode = 0;
    while (read_byte(buf, pos, opcode)) {
        if (opcode == 0xFF) break;

        if (opcode == 0xFA) {
            string meta_key, meta_val;
            if (!read_rdb_string(buf, pos, meta_key) ||
                !read_rdb_string(buf, pos, meta_val)) {
                cerr << "Invalid RDB metadata section\n";
                return;
            }
            continue;
        }
        if (opcode == 0xFE) {
            uint64_t db_index = 0;
            bool is_encoded = false;
            if (!read_rdb_length(buf, pos, db_index, is_encoded) || is_encoded) {
                cerr << "Invalid RDB database selector\n";
                return;
            }
            continue;
        }
        if (opcode == 0xFB) {
            uint64_t hash_size = 0, expire_size = 0;
            bool enc1 = false, enc2 = false;
            if (!read_rdb_length(buf, pos, hash_size, enc1) || enc1 ||
                !read_rdb_length(buf, pos, expire_size, enc2) || enc2) {
                cerr << "Invalid RDB hash table size\n";
                return;
            }
            continue;
        }

        optional<uint64_t> expire_ms;
        uint8_t value_type = opcode;
        if (opcode == 0xFD) {
            uint32_t expire_sec = 0;
            if (!read_u32_le(buf, pos, expire_sec) ||
                !read_byte(buf, pos, value_type)) {
                cerr << "Invalid RDB seconds expiry\n";
                return;
            }
            expire_ms = static_cast<uint64_t>(expire_sec) * 1000ULL;
        } else if (opcode == 0xFC) {
            uint64_t ts = 0;
            if (!read_u64_le(buf, pos, ts) ||
                !read_byte(buf, pos, value_type)) {
                cerr << "Invalid RDB milliseconds expiry\n";
                return;
            }
            expire_ms = ts;
        }

        if (value_type != 0x00) {
            cerr << "Unsupported RDB value type: " << static_cast<int>(value_type) << "\n";
            return;
        }

        string key, value;
        if (!read_rdb_string(buf, pos, key) || !read_rdb_string(buf, pos, value)) {
            cerr << "Invalid RDB key-value entry\n";
            return;
        }

        optional<chrono::steady_clock::time_point> expires_at;
        if (expire_ms) {
            auto sys_now = chrono::system_clock::now();
            auto now_ms = static_cast<uint64_t>(
                chrono::duration_cast<chrono::milliseconds>(sys_now.time_since_epoch()).count());
            if (*expire_ms <= now_ms) {
                continue;
            }
            uint64_t remaining_ms = *expire_ms - now_ms;
            expires_at = chrono::steady_clock::now() + chrono::milliseconds(remaining_ms);
        }

        store[move(key)] = Entry{move(value), expires_at};
    }
}

string execute_command(const vector<string> &cmd, ServerRole role) {
    string name = to_upper(cmd[0]);
    string response;

            if (name == "PING") {
                response = "+PONG\r\n";
            } else if (name == "REPLCONF") {
                response = "+OK\r\n";
            } else if (name == "PSYNC" && cmd.size() == 3) {
                response = "+FULLRESYNC " + string(master_replid) + " " +
                           to_string(current_repl_offset()) + "\r\n";
                response += "$" + to_string(sizeof(empty_rdb) - 1) + "\r\n";
                response.append(empty_rdb, sizeof(empty_rdb) - 1);
            } else if (name == "INFO" && (cmd.size() == 1 || cmd.size() == 2)) {
                if (cmd.size() == 1 || to_upper(cmd[1]) == "REPLICATION") {
                    response = encode_bulk_string(
                        "# Replication\r\nrole:" + server_role_name(role) +
                        "\r\nmaster_replid:" + master_replid +
                        "\r\nmaster_repl_offset:" + to_string(current_repl_offset()) + "\r\n");
                } else {
                    response = encode_bulk_string("");
                }
            } else if (name == "CONFIG" && cmd.size() >= 3 && to_upper(cmd[1]) == "GET") {
                vector<pair<string, string>> matches;
                for (size_t i = 2; i < cmd.size(); ++i) {
                    string param = to_upper(cmd[i]);
                    if (param == "DIR") {
                        matches.emplace_back("dir", server_config.dir);
                    } else if (param == "DBFILENAME") {
                        matches.emplace_back("dbfilename", server_config.dbfilename);
                    } else if (param == "APPENDONLY") {
                        matches.emplace_back("appendonly", server_config.appendonly);
                    } else if (param == "APPENDDIRNAME") {
                        matches.emplace_back("appenddirname", server_config.appenddirname);
                    } else if (param == "APPENDFILENAME") {
                        matches.emplace_back("appendfilename", server_config.appendfilename);
                    } else if (param == "APPENDFSYNC") {
                        matches.emplace_back("appendfsync", server_config.appendfsync);
                    }
                }
                response = "*" + to_string(matches.size() * 2) + "\r\n";
                for (const auto &[k, v] : matches) {
                    response += encode_bulk_string(k) + encode_bulk_string(v);
                }
            } else if (name == "KEYS" && cmd.size() == 2) {
                if (cmd[1] != "*") {
                    response = "*0\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto now = chrono::steady_clock::now();
                    vector<string> keys;
                    for (auto it = store.begin(); it != store.end(); ) {
                        if (it->second.expires_at && now >= *it->second.expires_at) {
                            ++key_versions[it->first];
                            it = store.erase(it);
                        } else {
                            keys.push_back(it->first);
                            ++it;
                        }
                    }
                    for (const auto &[k, lst] : lists) {
                        if (!lst.empty()) keys.push_back(k);
                    }
                    for (const auto &[k, st] : streams) {
                        (void)st;
                        keys.push_back(k);
                    }
                    response = "*" + to_string(keys.size()) + "\r\n";
                    for (const string &k : keys) {
                        response += encode_bulk_string(k);
                    }
                }
            } else if (name == "UNWATCH" && cmd.size() == 1) {
                response = "+OK\r\n";
            } else if (name == "ECHO" && cmd.size() == 2) {
                response = encode_bulk_string(cmd[1]);
            } else if (name == "SET" && (cmd.size() == 3 || cmd.size() == 5)) {
                optional<chrono::steady_clock::time_point> expires_at;
                if (cmd.size() == 5) {
                    string opt = to_upper(cmd[3]);
                    size_t ttl = 0;
                    if (!parse_nonneg_int(cmd[4], 0, cmd[4].size(), ttl) || ttl == 0) {
                        response = "-ERR invalid expire time in 'set' command\r\n";
                    } else if (opt == "PX") {
                        expires_at = chrono::steady_clock::now() + chrono::milliseconds(ttl);
                    } else if (opt == "EX") {
                        expires_at = chrono::steady_clock::now() + chrono::seconds(ttl);
                    } else {
                        response = "-ERR syntax error\r\n";
                    }
                }
                if (response.empty()) {
                    lock_guard<mutex> lock(store_mutex);
                    store[cmd[1]] = Entry{cmd[2], expires_at};
                    ++key_versions[cmd[1]];
                    response = "+OK\r\n";
                }
            } else if (name == "GET" && cmd.size() == 2) {
                lock_guard<mutex> lock(store_mutex);
                auto it = find_live(cmd[1]);
                response = (it != store.end()) ? encode_bulk_string(it->second.value) : "$-1\r\n";
            } else if (name == "SETBIT" && cmd.size() == 4) {
                size_t offset = 0;
                if (!parse_nonneg_int(cmd[2], 0, cmd[2].size(), offset) || offset > 0xFFFFFFFFULL) {
                    response = "-ERR bit offset is not an integer or out of range\r\n";
                } else if (cmd[3] != "0" && cmd[3] != "1") {
                    response = "-ERR bit is not an integer or out of range\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto it = find_live(cmd[1]);
                    if (it == store.end()) {
                        it = store.emplace(cmd[1], Entry{"", nullopt}).first;
                    }
                    string &val = it->second.value;
                    size_t byte_index = offset / 8;
                    unsigned int bit_pos = 7u - static_cast<unsigned int>(offset % 8);
                    if (val.size() <= byte_index) {
                        val.resize(byte_index + 1, '\0');
                    }
                    unsigned char byte = static_cast<unsigned char>(val[byte_index]);
                    int old_bit = (byte >> bit_pos) & 1;
                    if (cmd[3] == "1") {
                        byte |= static_cast<unsigned char>(1u << bit_pos);
                    } else {
                        byte &= static_cast<unsigned char>(~(1u << bit_pos));
                    }
                    val[byte_index] = static_cast<char>(byte);
                    ++key_versions[cmd[1]];
                    response = encode_integer(old_bit);
                }
            } else if (name == "GETBIT" && cmd.size() == 3) {
                size_t offset = 0;
                if (!parse_nonneg_int(cmd[2], 0, cmd[2].size(), offset) || offset > 0xFFFFFFFFULL) {
                    response = "-ERR bit offset is not an integer or out of range\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto it = find_live(cmd[1]);
                    size_t byte_index = offset / 8;
                    if (it == store.end() || byte_index >= it->second.value.size()) {
                        response = encode_integer(0);
                    } else {
                        unsigned int bit_pos = 7u - static_cast<unsigned int>(offset % 8);
                        unsigned char byte = static_cast<unsigned char>(it->second.value[byte_index]);
                        response = encode_integer((byte >> bit_pos) & 1);
                    }
                }
            } else if (name == "STRLEN" && cmd.size() == 2) {
                lock_guard<mutex> lock(store_mutex);
                auto it = find_live(cmd[1]);
                response = encode_integer(it != store.end() ? static_cast<long long>(it->second.value.size()) : 0);
            } else if (name == "BITCOUNT" && (cmd.size() == 2 || cmd.size() == 4)) {
                long long start = 0;
                long long end = 0;
                bool has_range = (cmd.size() == 4);
                if (has_range && (!parse_int(cmd[2], start) || !parse_int(cmd[3], end))) {
                    response = "-ERR value is not an integer or out of range\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto it = find_live(cmd[1]);
                    if (it == store.end() || it->second.value.empty()) {
                        response = encode_integer(0);
                    } else {
                        const string &val = it->second.value;
                        long long len = static_cast<long long>(val.size());
                        if (!has_range) {
                            start = 0;
                            end = len - 1;
                        } else {
                            if (start < 0) start += len;
                            if (end < 0) end += len;
                            if (start < 0) start = 0;
                            if (end >= len) end = len - 1;
                        }
                        long long count = 0;
                        if (start < len && end >= 0 && start <= end) {
                            for (long long i = start; i <= end; ++i) {
                                count += popcount(static_cast<unsigned char>(val[static_cast<size_t>(i)]));
                            }
                        }
                        response = encode_integer(count);
                    }
                }
            } else if (name == "INCR" && cmd.size() == 2) {
                lock_guard<mutex> lock(store_mutex);
                auto it = find_live(cmd[1]);
                if (it == store.end()) {
                    store[cmd[1]] = Entry{"1", nullopt};
                    ++key_versions[cmd[1]];
                    response = encode_integer(1);
                } else {
                    long long val = 0;
                    if (!parse_int(it->second.value, val) || val == LLONG_MAX) {
                        response = "-ERR value is not an integer or out of range\r\n";
                    } else {
                        ++val;
                        it->second.value = to_string(val);
                        ++key_versions[cmd[1]];
                        response = encode_integer(val);
                    }
                }
            } else if (name == "TYPE" && cmd.size() == 2) {
                lock_guard<mutex> lock(store_mutex);
                auto it = find_live(cmd[1]);
                if (it != store.end()) {
                    response = "+string\r\n";
                } else if (auto lit = lists.find(cmd[1]); lit != lists.end() && !lit->second.empty()) {
                    response = "+list\r\n";
                } else if (streams.find(cmd[1]) != streams.end()) {
                    response = "+stream\r\n";
                } else if (auto zit = zsets.find(cmd[1]); zit != zsets.end() && !zit->second.scores.empty()) {
                    response = "+zset\r\n";
                } else {
                    response = "+none\r\n";
                }
            } else if (name == "XADD" && cmd.size() >= 5 && (cmd.size() - 3) % 2 == 0) {
                lock_guard<mutex> lock(store_mutex);
                auto sit = streams.find(cmd[1]);
                bool has_last = (sit != streams.end() && !sit->second.empty());
                pair<uint64_t, uint64_t> last_id = has_last ? sit->second.back().id : pair<uint64_t, uint64_t>{0, 0};
                pair<uint64_t, uint64_t> id;

                if (cmd[2] == "*") {
                    uint64_t now_ms = static_cast<uint64_t>(
                        chrono::duration_cast<chrono::milliseconds>(
                            chrono::system_clock::now().time_since_epoch()).count());
                    if (has_last && now_ms <= last_id.first) {
                        id = {last_id.first, last_id.second + 1};
                    } else {
                        id = {now_ms, now_ms == 0 ? 1ULL : 0ULL};
                    }
                } else if (cmd[2].size() >= 3 && cmd[2].ends_with("-*")) {
                    uint64_t ms = 0;
                    auto [ptr, ec] = from_chars(cmd[2].data(), cmd[2].data() + cmd[2].size() - 2, ms);
                    if (ec != errc{} || ptr != cmd[2].data() + cmd[2].size() - 2) {
                        response = "-ERR Invalid stream ID specified as stream command argument\r\n";
                    } else if (has_last && ms < last_id.first) {
                        response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                    } else if (has_last && ms == last_id.first) {
                        id = {ms, last_id.second + 1};
                    } else {
                        id = {ms, ms == 0 ? 1ULL : 0ULL};
                    }
                } else {
                    if (!parse_stream_id(cmd[2], id)) {
                        response = "-ERR Invalid stream ID specified as stream command argument\r\n";
                    } else if (id.first == 0 && id.second == 0) {
                        response = "-ERR The ID specified in XADD must be greater than 0-0\r\n";
                    } else if (has_last && id <= last_id) {
                        response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                    }
                }

                if (response.empty()) {
                    StreamEntry entry;
                    entry.id = id;
                    for (size_t i = 3; i < cmd.size(); i += 2) {
                        entry.fields.emplace_back(cmd[i], cmd[i + 1]);
                    }
                    streams[cmd[1]].push_back(move(entry));
                    ++key_versions[cmd[1]];
                    stream_cv.notify_all();
                    response = encode_bulk_string(to_string(id.first) + "-" + to_string(id.second));
                }
            } else if (name == "XRANGE" && cmd.size() == 4) {
                pair<uint64_t, uint64_t> start_id, end_id;
                if (!parse_range_id(cmd[2], false, start_id) || !parse_range_id(cmd[3], true, end_id)) {
                    response = "-ERR Invalid stream ID specified as stream command argument\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto sit = streams.find(cmd[1]);
                    if (sit == streams.end() || sit->second.empty() || start_id > end_id) {
                        response = "*0\r\n";
                    } else {
                        const auto &entries = sit->second;
                        auto lo = lower_bound(entries.begin(), entries.end(), start_id,
                            [](const StreamEntry &e, const pair<uint64_t, uint64_t> &v) { return e.id < v; });
                        auto hi = upper_bound(lo, entries.end(), end_id,
                            [](const pair<uint64_t, uint64_t> &v, const StreamEntry &e) { return v < e.id; });
                        response = "*" + to_string(hi - lo) + "\r\n";
                        for (auto it = lo; it != hi; ++it) {
                            response += encode_stream_entry(*it);
                        }
                    }
                }
            } else if (name == "XREAD" && cmd.size() >= 4) {
                size_t idx = 1;
                optional<long long> block_ms;
                if (to_upper(cmd[idx]) == "BLOCK") {
                    long long ms = 0;
                    if (idx + 1 >= cmd.size() || !parse_int(cmd[idx + 1], ms) || ms < 0) {
                        response = "-ERR timeout is not an integer or out of range\r\n";
                    } else {
                        block_ms = ms;
                        idx += 2;
                    }
                }
                if (response.empty()) {
                    if (idx >= cmd.size() || to_upper(cmd[idx]) != "STREAMS" ||
                        cmd.size() - idx - 1 < 2 || (cmd.size() - idx - 1) % 2 != 0) {
                        response = "-ERR syntax error\r\n";
                    } else {
                        size_t keys_start = idx + 1;
                        size_t k = (cmd.size() - keys_start) / 2;
                        unique_lock<mutex> lock(store_mutex);
                        vector<pair<uint64_t, uint64_t>> ids(k);
                        bool ok = true;
                        for (size_t i = 0; i < k; ++i) {
                            const string &id_str = cmd[keys_start + k + i];
                            if (id_str == "$") {
                                auto sit = streams.find(cmd[keys_start + i]);
                                ids[i] = (sit != streams.end() && !sit->second.empty())
                                             ? sit->second.back().id
                                             : pair<uint64_t, uint64_t>{0, 0};
                            } else if (!parse_stream_id(id_str, ids[i])) {
                                ok = false;
                                break;
                            }
                        }
                        if (!ok) {
                            response = "-ERR Invalid stream ID specified as stream command argument\r\n";
                        } else {
                            auto collect = [&]() -> string {
                                vector<string> results;
                                for (size_t i = 0; i < k; ++i) {
                                    auto sit = streams.find(cmd[keys_start + i]);
                                    if (sit == streams.end() || sit->second.empty()) continue;
                                    const auto &entries = sit->second;
                                    auto lo = upper_bound(entries.begin(), entries.end(), ids[i],
                                        [](const pair<uint64_t, uint64_t> &v, const StreamEntry &e) { return v < e.id; });
                                    if (lo == entries.end()) continue;
                                    string block = "*2\r\n" + encode_bulk_string(cmd[keys_start + i]) +
                                                   "*" + to_string(entries.end() - lo) + "\r\n";
                                    for (auto it = lo; it != entries.end(); ++it) {
                                        block += encode_stream_entry(*it);
                                    }
                                    results.push_back(move(block));
                                }
                                if (results.empty()) return "";
                                string out = "*" + to_string(results.size()) + "\r\n";
                                for (const auto &b : results) out += b;
                                return out;
                            };

                            response = collect();
                            if (response.empty() && block_ms.has_value()) {
                                // shortcut: single global stream_cv wakes all blocked readers on any XADD; split per-key if contention grows.
                                if (*block_ms == 0) {
                                    stream_cv.wait(lock, [&] {
                                        response = collect();
                                        return !response.empty();
                                    });
                                } else {
                                    stream_cv.wait_for(lock, chrono::milliseconds(*block_ms), [&] {
                                        response = collect();
                                        return !response.empty();
                                    });
                                }
                            }
                            if (response.empty()) {
                                response = "*-1\r\n";
                            }
                        }
                    }
                }
            } else if ((name == "RPUSH" || name == "LPUSH") && cmd.size() >= 3) {
                lock_guard<mutex> lock(store_mutex);
                auto &lst = lists[cmd[1]];
                for (size_t i = 2; i < cmd.size(); ++i) {
                    if (name == "RPUSH") lst.push_back(cmd[i]);
                    else lst.push_front(cmd[i]);
                }
                long long pushed_len = static_cast<long long>(lst.size());

                auto wit = waiters.find(cmd[1]);
                if (wit != waiters.end()) {
                    auto &q = wit->second;
                    while (!q.empty() && !lst.empty()) {
                        auto w = q.front();
                        q.pop_front();
                        w->value = move(lst.front());
                        lst.pop_front();
                        w->cv.notify_one();
                    }
                    if (q.empty()) waiters.erase(wit);
                }
                if (lst.empty()) lists.erase(cmd[1]);
                ++key_versions[cmd[1]];

                response = encode_integer(pushed_len);
            } else if (name == "BLPOP" && cmd.size() == 3) {
                // shortcut: single-key BLPOP only; attach Waiter to all keys if multi-key BLPOP is needed.
                double timeout = 0;
                if (!parse_nonneg_double(cmd[2], timeout)) {
                    response = "-ERR timeout is not a float or out of range\r\n";
                } else {
                    unique_lock<mutex> lock(store_mutex);
                    auto it = lists.find(cmd[1]);
                    if (it != lists.end() && !it->second.empty()) {
                        string val = move(it->second.front());
                        it->second.pop_front();
                        if (it->second.empty()) lists.erase(it);
                        ++key_versions[cmd[1]];
                        response = "*2\r\n" + encode_bulk_string(cmd[1]) + encode_bulk_string(val);
                    } else {
                        auto w = make_shared<Waiter>();
                        waiters[cmd[1]].push_back(w);
                        if (timeout == 0) {
                            w->cv.wait(lock, [&] { return w->value.has_value(); });
                        } else {
                            w->cv.wait_for(lock, chrono::duration<double>(timeout),
                                           [&] { return w->value.has_value(); });
                        }
                        if (w->value.has_value()) {
                            response = "*2\r\n" + encode_bulk_string(cmd[1]) + encode_bulk_string(*w->value);
                        } else {
                            auto wit = waiters.find(cmd[1]);
                            if (wit != waiters.end()) {
                                auto &q = wit->second;
                                q.erase(remove(q.begin(), q.end(), w), q.end());
                                if (q.empty()) waiters.erase(wit);
                            }
                            response = "*-1\r\n";
                        }
                    }
                }
            } else if (name == "LLEN" && cmd.size() == 2) {
                lock_guard<mutex> lock(store_mutex);
                auto it = lists.find(cmd[1]);
                response = encode_integer(it != lists.end() ? static_cast<long long>(it->second.size()) : 0);
            } else if (name == "LPOP" && cmd.size() == 2) {
                lock_guard<mutex> lock(store_mutex);
                auto it = lists.find(cmd[1]);
                if (it == lists.end() || it->second.empty()) {
                    response = "$-1\r\n";
                } else {
                    response = encode_bulk_string(it->second.front());
                    it->second.pop_front();
                    if (it->second.empty()) lists.erase(it);
                    ++key_versions[cmd[1]];
                }
            } else if (name == "LPOP" && cmd.size() == 3) {
                size_t count = 0;
                if (!parse_nonneg_int(cmd[2], 0, cmd[2].size(), count)) {
                    response = "-ERR value is out of range, must be positive\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto it = lists.find(cmd[1]);
                    if (it == lists.end() || it->second.empty()) {
                        response = "$-1\r\n";
                    } else {
                        size_t n = min(count, it->second.size());
                        response = "*" + to_string(n) + "\r\n";
                        for (size_t i = 0; i < n; ++i) {
                            response += encode_bulk_string(it->second.front());
                            it->second.pop_front();
                        }
                        if (it->second.empty()) lists.erase(it);
                        if (n > 0) ++key_versions[cmd[1]];
                    }
                }
            } else if (name == "LRANGE" && cmd.size() == 4) {
                long long start = 0, stop = 0;
                if (!parse_int(cmd[2], start) || !parse_int(cmd[3], stop)) {
                    response = "-ERR value is not an integer or out of range\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto it = lists.find(cmd[1]);
                    if (it == lists.end() || it->second.empty()) {
                        response = "*0\r\n";
                    } else {
                        const auto &lst = it->second;
                        long long n = static_cast<long long>(lst.size());
                        if (start < 0) start += n;
                        if (stop < 0) stop += n;
                        if (start < 0) start = 0;
                        if (start > stop || start >= n) {
                            response = "*0\r\n";
                        } else {
                            if (stop >= n) stop = n - 1;
                            response = "*" + to_string(stop - start + 1) + "\r\n";
                            for (long long i = start; i <= stop; ++i) {
                                response += encode_bulk_string(lst[static_cast<size_t>(i)]);
                            }
                        }
                    }
                }
            } else if (name == "ZADD" && cmd.size() >= 4 && cmd.size() % 2 == 0) {
                vector<pair<double, string>> entries;
                entries.reserve((cmd.size() - 2) / 2);
                bool valid = true;
                for (size_t i = 2; i < cmd.size(); i += 2) {
                    double score = 0;
                    if (!parse_double(cmd[i], score)) {
                        valid = false;
                        break;
                    }
                    entries.emplace_back(score, cmd[i + 1]);
                }
                if (!valid) {
                    response = "-ERR value is not a valid float\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto &zs = zsets[cmd[1]];
                    long long added = 0;
                    for (const auto &[score, member] : entries) {
                        added += zs.add(member, score);
                    }
                    ++key_versions[cmd[1]];
                    response = encode_integer(added);
                }
            } else if (name == "ZRANK" && cmd.size() == 3) {
                lock_guard<mutex> lock(store_mutex);
                auto zit = zsets.find(cmd[1]);
                if (zit == zsets.end()) {
                    response = "$-1\r\n";
                } else {
                    auto mit = zit->second.scores.find(cmd[2]);
                    if (mit == zit->second.scores.end()) {
                        response = "$-1\r\n";
                    } else {
                        response = encode_integer(static_cast<long long>(
                            zit->second.ordered.order_of_key({mit->second, cmd[2]})));
                    }
                }
            } else if (name == "ZRANGE" && cmd.size() == 4) {
                long long start = 0;
                long long stop = 0;
                if (!parse_int(cmd[2], start) || !parse_int(cmd[3], stop)) {
                    response = "-ERR value is not an integer or out of range\r\n";
                } else {
                    lock_guard<mutex> lock(store_mutex);
                    auto zit = zsets.find(cmd[1]);
                    if (zit == zsets.end() || zit->second.ordered.empty()) {
                        response = "*0\r\n";
                    } else {
                        const auto &ord = zit->second.ordered;
                        long long n = static_cast<long long>(ord.size());
                        if (start < 0) start += n;
                        if (stop < 0) stop += n;
                        if (start < 0) start = 0;
                        if (stop >= n) stop = n - 1;
                        if (start > stop || start >= n) {
                            response = "*0\r\n";
                        } else {
                            response = "*" + to_string(stop - start + 1) + "\r\n";
                            auto it = ord.find_by_order(static_cast<size_t>(start));
                            for (long long i = start; i <= stop; ++i, ++it) {
                                response += encode_bulk_string(it->second);
                            }
                        }
                    }
                }
            } else if (name == "ZCARD" && cmd.size() == 2) {
                lock_guard<mutex> lock(store_mutex);
                auto zit = zsets.find(cmd[1]);
                response = encode_integer(zit == zsets.end() ? 0 : static_cast<long long>(zit->second.scores.size()));
            } else if (name == "ZSCORE" && cmd.size() == 3) {
                lock_guard<mutex> lock(store_mutex);
                auto zit = zsets.find(cmd[1]);
                if (zit == zsets.end()) {
                    response = "$-1\r\n";
                } else {
                    auto mit = zit->second.scores.find(cmd[2]);
                    if (mit == zit->second.scores.end()) {
                        response = "$-1\r\n";
                    } else {
                        char buf[64];
                        auto [ptr, ec] = to_chars(buf, buf + sizeof(buf), mit->second);
                        response = encode_bulk_string(string(buf, ptr));
                    }
                }
            } else if (name == "ZREM" && cmd.size() >= 3) {
                lock_guard<mutex> lock(store_mutex);
                auto zit = zsets.find(cmd[1]);
                long long removed = 0;
                if (zit != zsets.end()) {
                    for (size_t i = 2; i < cmd.size(); ++i) {
                        removed += zit->second.remove(cmd[i]);
                    }
                    if (removed > 0) {
                        ++key_versions[cmd[1]];
                    }
                    if (zit->second.scores.empty()) {
                        zsets.erase(zit);
                    }
                }
                response = encode_integer(removed);
            } else {
                response = "-ERR unknown command\r\n";
            }

    return response;
}

bool send_all(int fd, const string &data);

enum class RespReadResult {
    Command,
    Closed,
    SocketError,
    ProtocolError
};

RespReadResult read_next_resp_command(
    int fd,
    string &inbuf,
    vector<string> &cmd,
    size_t *command_bytes = nullptr
) {
    char buffer[4096];
    while (true) {
        int status = parse_resp_array(inbuf, cmd, command_bytes);
        if (status == 1) return RespReadResult::Command;
        if (status == -1) return RespReadResult::ProtocolError;

        ssize_t bytes = recv(fd, buffer, sizeof(buffer), 0);
        if (bytes < 0 && errno == EINTR) continue;
        if (bytes == 0) return RespReadResult::Closed;
        if (bytes < 0) return RespReadResult::SocketError;

        inbuf.append(buffer, static_cast<size_t>(bytes));
    }
}

bool is_write_command(const vector<string> &cmd) {
    if (cmd.empty()) return false;

    string name = to_upper(cmd[0]);
    return name == "SET" || name == "SETBIT" || name == "INCR" || name == "XADD" ||
           name == "LPUSH" || name == "RPUSH" || name == "LPOP" ||
           name == "ZADD" || name == "ZREM";
}

string encode_resp_command(const vector<string> &cmd) {
    string encoded = "*" + to_string(cmd.size()) + "\r\n";
    for (const string &arg : cmd) {
        encoded += encode_bulk_string(arg);
    }
    return encoded;
}

void register_replica(int fd) {
    lock_guard<mutex> lock(replicas_mutex);
    auto it = find_if(replicas.begin(), replicas.end(),
                      [fd](const ReplicaInfo &r) { return r.fd == fd; });
    if (it == replicas.end()) {
        replicas.push_back(ReplicaInfo{fd, 0});
    }
}

void unregister_replica(int fd) {
    lock_guard<mutex> lock(replicas_mutex);
    size_t old_size = replicas.size();
    replicas.erase(remove_if(replicas.begin(), replicas.end(),
                             [fd](const ReplicaInfo &r) { return r.fd == fd; }),
                   replicas.end());
    if (replicas.size() != old_size) {
        wait_cv.notify_all();
    }
}

void update_replica_ack(int fd, uint64_t offset) {
    lock_guard<mutex> lock(replicas_mutex);
    for (auto &r : replicas) {
        if (r.fd == fd) {
            if (offset > r.ack_offset) {
                r.ack_offset = offset;
            }
            wait_cv.notify_all();
            return;
        }
    }
}

bool broadcast_to_replicas_locked(const string &encoded) {
    bool sent_any = false;
    auto it = replicas.begin();
    while (it != replicas.end()) {
        if (!send_all(it->fd, encoded)) {
            cerr << "Failed to propagate command to replica\n";
            it = replicas.erase(it);
        } else {
            sent_any = true;
            ++it;
        }
    }
    return sent_any;
}

void propagate_command(const vector<string> &cmd) {
    const string encoded = encode_resp_command(cmd);
    lock_guard<mutex> lock(replicas_mutex);
    if (replicas.empty()) return;
    if (broadcast_to_replicas_locked(encoded)) {
        master_repl_offset += encoded.size();
        last_write_offset = master_repl_offset;
    }
}

string handle_wait(long long num_replicas, long long timeout_ms) {
    unique_lock<mutex> lock(replicas_mutex);
    if (replicas.empty()) {
        return encode_integer(0);
    }

    uint64_t target_offset = last_write_offset;
    if (target_offset == 0) {
        return encode_integer(static_cast<long long>(replicas.size()));
    }

    auto count_acked = [&]() -> long long {
        long long count = 0;
        for (const auto &r : replicas) {
            if (r.ack_offset >= target_offset) ++count;
        }
        return count;
    };

    long long acked = count_acked();
    if (acked < num_replicas && last_write_offset > last_getack_write_offset) {
        const string getack = encode_resp_command({"REPLCONF", "GETACK", "*"});
        if (!broadcast_to_replicas_locked(getack)) {
            wait_cv.notify_all();
            return encode_integer(0);
        }
        master_repl_offset += getack.size();
        last_getack_write_offset = last_write_offset;
    }

    if (acked < num_replicas) {
        auto deadline = chrono::steady_clock::now() + chrono::milliseconds(timeout_ms);
        wait_cv.wait_until(lock, deadline, [&] {
            return count_acked() >= num_replicas || replicas.empty();
        });
        acked = count_acked();
    }

    return encode_integer(acked);
}

bool parse_active_incr_filename(const filesystem::path &manifest_path, string &out) {
    ifstream in(manifest_path);
    if (!in) return false;

    out.clear();
    string line;
    while (getline(in, line)) {
        istringstream iss(line);
        string kw_file, filename, kw_seq, seq, kw_type, type;
        if (iss >> kw_file >> filename >> kw_seq >> seq >> kw_type >> type) {
            if (kw_file == "file" && kw_seq == "seq" && kw_type == "type" && type == "i") {
                out = filename;
            }
        }
    }
    return !out.empty();
}

void replay_aof_file(const filesystem::path &aof_file, ServerRole role) {
    ifstream in(aof_file, ios::binary);
    if (!in) return;

    string buf(
        (istreambuf_iterator<char>(in)),
        istreambuf_iterator<char>()
    );
    while (!buf.empty()) {
        vector<string> cmd;
        int status = parse_resp_array(buf, cmd);
        if (status == 1) {
            if (!cmd.empty()) {
                execute_command(cmd, role);
            }
        } else {
            cerr << "Failed to replay remaining AOF data from " << aof_file << "\n";
            break;
        }
    }
}

bool init_aof(ServerRole role) {
    if (to_upper(server_config.appendonly) != "YES") return true;

    filesystem::path aof_dir =
        filesystem::path(server_config.dir) / server_config.appenddirname;
    error_code ec;
    filesystem::create_directories(aof_dir, ec);
    if (ec) {
        cerr << "Failed to create AOF directory " << aof_dir << ": " << ec.message() << "\n";
        return false;
    }

    filesystem::path manifest_file = aof_dir / (server_config.appendfilename + ".manifest");
    string incr_filename;
    bool manifest_existed = filesystem::exists(manifest_file);
    if (manifest_existed) {
        if (!parse_active_incr_filename(manifest_file, incr_filename)) {
            cerr << "No incremental AOF file found in manifest " << manifest_file << "\n";
            return false;
        }
    } else {
        incr_filename = server_config.appendfilename + ".1.incr.aof";
        ofstream manifest_out(manifest_file, ios::binary | ios::trunc);
        if (!manifest_out) {
            cerr << "Failed to create AOF manifest " << manifest_file << "\n";
            return false;
        }
        manifest_out << "file " << incr_filename << " seq 1 type i\n";
        manifest_out.flush();
        if (!manifest_out) {
            cerr << "Failed to write AOF manifest " << manifest_file << "\n";
            return false;
        }
    }

    filesystem::path aof_file = aof_dir / incr_filename;
    if (manifest_existed) {
        replay_aof_file(aof_file, role);
    }

    aof_fd = open(aof_file.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (aof_fd < 0) {
        cerr << "Failed to open AOF file " << aof_file << ": " << strerror(errno) << "\n";
        return false;
    }
    return true;
}

void append_to_aof(const vector<string> &cmd) {
    if (aof_fd < 0) return;

    const string encoded = encode_resp_command(cmd);
    lock_guard<mutex> lock(aof_mutex);
    size_t written = 0;
    while (written < encoded.size()) {
        ssize_t n = write(aof_fd, encoded.data() + written, encoded.size() - written);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) {
            cerr << "Failed to write to AOF file: " << strerror(errno) << "\n";
            return;
        }
        written += static_cast<size_t>(n);
    }

    if (to_upper(server_config.appendfsync) == "ALWAYS") {
        while (fsync(aof_fd) < 0 && errno == EINTR) {}
    }
}

string execute_and_propagate(const vector<string> &cmd, ServerRole role) {
    if (role != ServerRole::Master || !is_write_command(cmd)) {
        return execute_command(cmd, role);
    }

    lock_guard<mutex> lock(propagation_mutex);
    string response = execute_command(cmd, role);
    if (!response.empty() && response[0] != '-') {
        append_to_aof(cmd);
        propagate_command(cmd);
    }
    return response;
}

void handle_client(int client_fd, ServerRole role) {
    auto conn = make_shared<ClientConn>(client_fd);
    string inbuf;
    bool in_multi = false;
    vector<vector<string>> tx_queue;
    unordered_map<string, uint64_t> watched;
    unordered_set<string> subscribed_channels;

    while (true) {
        vector<string> cmd;
        RespReadResult read_result = read_next_resp_command(client_fd, inbuf, cmd);
        if (read_result == RespReadResult::Closed) break;
        if (read_result == RespReadResult::SocketError) {
            cerr << "Failed to read from client: " << strerror(errno) << "\n";
            break;
        }
        if (read_result == RespReadResult::ProtocolError) {
            const string err = "-ERR protocol error\r\n";
            send_to_client(conn, err);
            break;
        }
        if (cmd.empty()) continue;

        string name = to_upper(cmd[0]);
        string response;

        if (!subscribed_channels.empty() &&
            allowed_in_pubsub.find(name) == allowed_in_pubsub.end()) {
            response = "-ERR Can't execute '" + to_lower(cmd[0]) +
                       "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n";
        } else if (!subscribed_channels.empty() && name == "PING") {
            if (cmd.size() == 1) {
                response = "*2\r\n" + encode_bulk_string("pong") + encode_bulk_string("");
            } else if (cmd.size() == 2) {
                response = "*2\r\n" + encode_bulk_string("pong") + encode_bulk_string(cmd[1]);
            } else {
                response = "-ERR wrong number of arguments for 'ping' command\r\n";
            }
        } else if (name == "MULTI" && cmd.size() == 1) {
            if (in_multi) {
                response = "-ERR MULTI calls can not be nested\r\n";
            } else {
                in_multi = true;
                tx_queue.clear();
                response = "+OK\r\n";
            }
        } else if (name == "EXEC" && cmd.size() == 1) {
            if (!in_multi) {
                response = "-ERR EXEC without MULTI\r\n";
            } else {
                in_multi = false;
                bool dirty = false;
                if (!watched.empty()) {
                    lock_guard<mutex> lock(store_mutex);
                    for (const auto &[k, ver] : watched) {
                        find_live(k);
                        if (key_version(k) != ver) {
                            dirty = true;
                            break;
                        }
                    }
                }
                watched.clear();
                if (dirty) {
                    tx_queue.clear();
                    response = "*-1\r\n";
                } else {
                    // shortcut: each queued command locks store_mutex individually; hold one lock across EXEC if cross-client atomicity is needed.
                    response = "*" + to_string(tx_queue.size()) + "\r\n";
                    for (const auto &qcmd : tx_queue) {
                        response += execute_and_propagate(qcmd, role);
                    }
                    tx_queue.clear();
                }
            }
        } else if (name == "DISCARD" && cmd.size() == 1) {
            if (!in_multi) {
                response = "-ERR DISCARD without MULTI\r\n";
            } else {
                in_multi = false;
                tx_queue.clear();
                watched.clear();
                response = "+OK\r\n";
            }
        } else if (name == "WATCH" && cmd.size() >= 2) {
            if (in_multi) {
                response = "-ERR WATCH inside MULTI is not allowed\r\n";
            } else {
                lock_guard<mutex> lock(store_mutex);
                for (size_t i = 1; i < cmd.size(); ++i) {
                    find_live(cmd[i]);
                    watched.try_emplace(cmd[i], key_version(cmd[i]));
                }
                response = "+OK\r\n";
            }
        } else if (name == "UNWATCH" && cmd.size() == 1 && !in_multi) {
            watched.clear();
            response = "+OK\r\n";
        } else if (role == ServerRole::Master && name == "REPLCONF" &&
                   cmd.size() == 3 && to_upper(cmd[1]) == "ACK") {
            size_t offset = 0;
            if (parse_nonneg_int(cmd[2], 0, cmd[2].size(), offset)) {
                update_replica_ack(client_fd, static_cast<uint64_t>(offset));
            }
            continue;
        } else if (name == "WAIT" && cmd.size() == 3) {
            long long num_replicas = 0;
            long long timeout_ms = 0;
            if (!parse_int(cmd[1], num_replicas) || num_replicas < 0 ||
                !parse_int(cmd[2], timeout_ms) || timeout_ms < 0) {
                response = "-ERR value is not an integer or out of range\r\n";
            } else {
                response = handle_wait(num_replicas, timeout_ms);
            }
        } else if (name == "SUBSCRIBE") {
            if (cmd.size() < 2) {
                response = "-ERR wrong number of arguments for 'subscribe' command\r\n";
            } else {
                for (size_t i = 1; i < cmd.size(); ++i) {
                    size_t count = subscribe_channel(conn, cmd[i], subscribed_channels);
                    response += "*3\r\n" +
                                encode_bulk_string("subscribe") +
                                encode_bulk_string(cmd[i]) +
                                encode_integer(static_cast<long long>(count));
                }
            }
        } else if (name == "UNSUBSCRIBE") {
            if (cmd.size() == 1) {
                if (subscribed_channels.empty()) {
                    response = "*3\r\n" +
                               encode_bulk_string("unsubscribe") +
                               "$-1\r\n" +
                               encode_integer(0);
                } else {
                    vector<string> channels(subscribed_channels.begin(), subscribed_channels.end());
                    for (const auto &ch : channels) {
                        size_t count = unsubscribe_channel(conn, ch, subscribed_channels);
                        response += "*3\r\n" +
                                    encode_bulk_string("unsubscribe") +
                                    encode_bulk_string(ch) +
                                    encode_integer(static_cast<long long>(count));
                    }
                }
            } else {
                for (size_t i = 1; i < cmd.size(); ++i) {
                    size_t count = unsubscribe_channel(conn, cmd[i], subscribed_channels);
                    response += "*3\r\n" +
                                encode_bulk_string("unsubscribe") +
                                encode_bulk_string(cmd[i]) +
                                encode_integer(static_cast<long long>(count));
                }
            }
        } else if (name == "PUBLISH") {
            if (cmd.size() != 3) {
                response = "-ERR wrong number of arguments for 'publish' command\r\n";
            } else {
                response = encode_integer(publish_message(cmd[1], cmd[2]));
            }
        } else if (in_multi) {
            tx_queue.push_back(move(cmd));
            response = "+QUEUED\r\n";
        } else {
            response = execute_and_propagate(cmd, role);
        }

        if (!send_to_client(conn, response)) {
            close_client(conn, subscribed_channels);
            return;
        }
        if (role == ServerRole::Master && name == "PSYNC" && cmd.size() == 3) {
            register_replica(client_fd);
        }
    }

    close_client(conn, subscribed_channels);
}
int connect_to_master(const MasterEndpoint &master) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    addrinfo *addresses = nullptr;
    int result = getaddrinfo(master.host.c_str(), master.port.c_str(), &hints, &addresses);
    if (result != 0) {
        cerr << "Failed to resolve master: " << gai_strerror(result) << "\n";
        return -1;
    }

    int master_fd = -1;
    int last_error = 0;

    for (addrinfo *address = addresses; address != nullptr; address = address->ai_next) {
        int candidate = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
        if (candidate < 0) {
            last_error = errno;
            continue;
        }

        if (connect(candidate, address->ai_addr, address->ai_addrlen) == 0) {
            master_fd = candidate;
            break;
        }

        last_error = errno;
        close(candidate);
    }

    freeaddrinfo(addresses);

    if (master_fd < 0) {
        cerr << "Failed to connect to master: " << strerror(last_error) << "\n";
    }

    return master_fd;
}

bool send_all(int fd, const string &data) {
    size_t sent = 0;

    while (sent < data.size()) {
        ssize_t result = send(
            fd,
            data.data() + sent,
            data.size() - sent,
            MSG_NOSIGNAL
        );

        if (result < 0 && errno == EINTR) continue;
        if (result <= 0) return false;

        sent += static_cast<size_t>(result);
    }

    return true;
}

bool read_resp_line(int fd, string &line) {
    line.clear();

    while (true) {
        char byte;
        ssize_t result = recv(fd, &byte, 1, 0);

        if (result < 0 && errno == EINTR) continue;
        if (result <= 0) return false;

        line.push_back(byte);
        if (byte == '\n') {
            return line.size() >= 2 && line[line.size() - 2] == '\r';
        }
    }
}

bool discard_exact_bytes(int fd, size_t bytes_to_discard) {
    char buffer[4096];
    while (bytes_to_discard > 0) {
        size_t chunk_size = min(bytes_to_discard, sizeof(buffer));
        ssize_t bytes = recv(fd, buffer, chunk_size, 0);
        if (bytes < 0 && errno == EINTR) continue;
        if (bytes <= 0) return false;
        bytes_to_discard -= static_cast<size_t>(bytes);
    }
    return true;
}

bool receive_full_sync(int fd) {
    string response;
    if (!read_resp_line(fd, response) || !response.starts_with("+FULLRESYNC ")) {
        cerr << "Failed to read FULLRESYNC response from master\n";
        return false;
    }

    string rdb_header;
    if (!read_resp_line(fd, rdb_header) || rdb_header.size() < 4 ||
        rdb_header[0] != '$' || rdb_header.back() != '\n' ||
        rdb_header[rdb_header.size() - 2] != '\r') {
        cerr << "Invalid RDB bulk header from master\n";
        return false;
    }

    size_t rdb_size = 0;
    if (!parse_nonneg_int(
            rdb_header, 1, rdb_header.size() - 2, rdb_size)) {
        cerr << "Invalid RDB bulk length from master\n";
        return false;
    }
    if (!discard_exact_bytes(fd, rdb_size)) {
        cerr << "Failed to read RDB payload from master\n";
        return false;
    }
    return true;
}

void read_replication_commands(int master_fd) {
    string inbuf;
    uint64_t processed_offset = 0;

    while (true) {
        vector<string> cmd;
        size_t command_bytes = 0;
        RespReadResult read_result =
            read_next_resp_command(master_fd, inbuf, cmd, &command_bytes);
        if (read_result == RespReadResult::Closed) {
            cerr << "Replication connection closed by master\n";
            break;
        }
        if (read_result == RespReadResult::SocketError) {
            cerr << "Failed to read replication stream from master: "
                 << strerror(errno) << "\n";
            break;
        }
        if (read_result == RespReadResult::ProtocolError) {
            cerr << "Invalid command received from master\n";
            break;
        }
        if (!cmd.empty()) {
            execute_command(cmd, ServerRole::Replica);
            if (cmd.size() == 3 && to_upper(cmd[0]) == "REPLCONF" &&
                to_upper(cmd[1]) == "GETACK") {
                const string ack = encode_resp_command({
                    "REPLCONF", "ACK", to_string(processed_offset)
                });
                if (!send_all(master_fd, ack)) {
                    cerr << "Failed to send replication ACK to master\n";
                    break;
                }
            }
            processed_offset += static_cast<uint64_t>(command_bytes);
        }
    }

    close(master_fd);
}

bool send_and_expect_reply(
    int fd,
    const string &command,
    const string &expected_reply,
    const string &command_name
) {
    if (!send_all(fd, command)) {
        cerr << "Failed to send " << command_name << " to master\n";
        return false;
    }

    string response;
    if (!read_resp_line(fd, response)) {
        cerr << "Failed to read response to " << command_name << " from master\n";
        return false;
    }

    if (response != expected_reply) {
        cerr << "Unexpected response to " << command_name << " from master\n";
        return false;
    }
    return true;
}

int main(int argc, char **argv) {

  cout << unitbuf;
  cerr << unitbuf;
  size_t port = 6379;
  ServerRole server_role = ServerRole::Master;
  optional<MasterEndpoint> master_endpoint;
  server_config.dir = filesystem::current_path().string();
    for (int i = 1; i < argc; ++i) {
        string arg = argv[i];
        if (arg == "--port") {
            if (i + 1 >= argc) {
                cerr << "Missing value for --port\n";
                return 1;
            }
            string val = argv[++i];
            if (!parse_nonneg_int(val, 0, val.size(), port) || port < 1 || port > 65535) {
                cerr << "Invalid port: " << val << "\n";
                return 1;
            }
        } else if (arg == "--replicaof") {
        if (i + 1 >= argc) {
            cerr << "Missing value for --replicaof\n";
            return 1;
        }

        istringstream endpoint(argv[++i]);
        string host, master_port, extra;
            if (!(endpoint >> host >> master_port) || (endpoint >> extra)) {
                cerr << "Invalid value for --replicaof\n";
                return 1;
            }

            size_t parsed_port = 0;
            if (!parse_nonneg_int(master_port, 0, master_port.size(), parsed_port) ||
                parsed_port < 1 || parsed_port > 65535) {
                cerr << "Invalid master port: " << master_port << "\n";
                return 1;
            }

            master_endpoint = MasterEndpoint{host, master_port};
            server_role = ServerRole::Replica;
        } else if (arg == "--dir") {
            if (i + 1 >= argc) {
                cerr << "Missing value for --dir\n";
                return 1;
            }
            server_config.dir = argv[++i];
        } else if (arg == "--dbfilename") {
            if (i + 1 >= argc) {
                cerr << "Missing value for --dbfilename\n";
                return 1;
            }
            server_config.dbfilename = argv[++i];
        } else if (arg == "--appendonly") {
            if (i + 1 >= argc) {
                cerr << "Missing value for --appendonly\n";
                return 1;
            }
            server_config.appendonly = argv[++i];
        } else if (arg == "--appenddirname") {
            if (i + 1 >= argc) {
                cerr << "Missing value for --appenddirname\n";
                return 1;
            }
            server_config.appenddirname = argv[++i];
        } else if (arg == "--appendfilename") {
            if (i + 1 >= argc) {
                cerr << "Missing value for --appendfilename\n";
                return 1;
            }
            server_config.appendfilename = argv[++i];
        } else if (arg == "--appendfsync") {
            if (i + 1 >= argc) {
                cerr << "Missing value for --appendfsync\n";
                return 1;
            }
            server_config.appendfsync = argv[++i];
        } 
    }

    load_rdb_file(server_config.dir, server_config.dbfilename);

    if (!init_aof(server_role)) {
        return 1;
    }
  
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0) {
   cerr << "Failed to create server socket\n";
   return 1;
  }
  
  // Since the tester restarts your program quite often, setting SO_REUSEADDR
  // ensures that we don't run into 'Address already in use' errors
  int reuse = 1;
  if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
    cerr << "setsockopt failed\n";
    return 1;
  }
  
  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = htons(port);
  
  if (::bind(server_fd, (struct sockaddr *) &server_addr, sizeof(server_addr)) != 0) {
    cerr << "Failed to bind to port " << port << "\n";
    return 1;
  }
  
  int connection_backlog = 5;
  if (listen(server_fd, connection_backlog) != 0) {
    cerr << "listen failed\n";
    return 1;
  }
  
  struct sockaddr_in client_addr;
  int client_addr_len = sizeof(client_addr);
  cout << "Waiting for a client to connect...\n";

  // You can use print statements as follows for debugging, they'll be visible when running tests.
  cout << "Logs from your program will appear here!\n";


  int master_fd = -1;

    if (master_endpoint) {
        master_fd = connect_to_master(*master_endpoint);
        if (master_fd < 0) {
            close(server_fd);
            return 1;
        }

        const string ping = "*1\r\n$4\r\nPING\r\n";
        if (!send_and_expect_reply(master_fd, ping, "+PONG\r\n", "PING")) {
            close(master_fd);
            close(server_fd);
            return 1;
        }

        const string listening_port =
            "*3\r\n" + encode_bulk_string("REPLCONF") +
            encode_bulk_string("listening-port") + encode_bulk_string(to_string(port));
        if (!send_and_expect_reply(
                master_fd, listening_port, "+OK\r\n", "REPLCONF listening-port")) {
            close(master_fd);
            close(server_fd);
            return 1;
        }

        const string capa =
            "*3\r\n" + encode_bulk_string("REPLCONF") +
            encode_bulk_string("capa") + encode_bulk_string("psync2");
        if (!send_and_expect_reply(master_fd, capa, "+OK\r\n", "REPLCONF capa")) {
            close(master_fd);
            close(server_fd);
            return 1;
        }

        const string psync =
            "*3\r\n" + encode_bulk_string("PSYNC") +
            encode_bulk_string("?") + encode_bulk_string("-1");
        if (!send_all(master_fd, psync)) {
            cerr << "Failed to send PSYNC to master\n";
            close(master_fd);
            close(server_fd);
            return 1;
        }

        if (!receive_full_sync(master_fd)) {
            close(master_fd);
            close(server_fd);
            return 1;
        }

        thread(read_replication_commands, master_fd).detach();
    }
  
  while (true) {
    int client_fd = accept(server_fd, (struct sockaddr *) &client_addr, (socklen_t *) &client_addr_len);
    cout << "Client connected\n";
      if (client_fd < 0) continue;
      thread(handle_client, client_fd, server_role).detach();
      
  }

  if (aof_fd >= 0) close(aof_fd);
  close(server_fd);
  return 0;

}
