// Feeds arbitrary bytes to every decoder that reads from the network. Each one
// must either accept them or report a malformed request, and nothing else. What
// it accepts must stay the same when it is encoded and decoded again.

#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>

#include "common/bytes.h"
#include "common/error.h"
#include "protocol/messages.h"
#include "storage/record.h"

using namespace mk;
using namespace mk::protocol;

namespace {

[[noreturn]] void fail(std::string_view what) {
    std::cerr << "FAILED: " << what << '\n';
    std::abort();
}

// Runs `decode` and returns false if it refused the bytes in the proper way.
template <typename Decode>
bool accepted(Decode decode) {
    try {
        decode();
        return true;
    } catch (const Error& e) {
        if (e.code() != ErrorCode::kMalformedRequest && e.code() != ErrorCode::kCorruptData) {
            fail("refused with the wrong error");
        }
        return false;
    }
}

template <typename Message>
std::string encoded(const Message& message) {
    ByteWriter w;
    message.encode(w);
    return w.take();
}

template <typename Message>
void check(std::string_view bytes) {
    std::string first;
    const bool ok = accepted([&] {
        ByteReader r(bytes);
        first = encoded(Message::decode(r));
    });
    if (!ok) return;
    ByteReader r(first);
    const std::string second = encoded(Message::decode(r));
    if (r.remaining() != 0) fail("did not read all that it wrote");
    if (second != first) fail("changed when it was encoded and decoded again");
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size == 0) return 0;
    const std::string_view bytes(reinterpret_cast<const char*>(data) + 1, size - 1);
    switch (data[0] % 21) {
        case 0:
            accepted([&] {
                ByteReader r(bytes);
                RequestHeader::decode(r);
            });
            break;
        case 1: check<ResponseHeader>(bytes); break;
        case 2: check<CreateTopicRequest>(bytes); break;
        case 3: check<TopicList>(bytes); break;
        case 4: check<DescribeTopicRequest>(bytes); break;
        case 5: check<ProduceRequest>(bytes); break;
        case 6: check<ProduceResponse>(bytes); break;
        case 7: check<FetchRequest>(bytes); break;
        case 8:
            accepted([&] {
                ByteReader r(bytes);
                FetchResponse::decode(r);
            });
            break;
        case 9: check<ListOffsetsRequest>(bytes); break;
        case 10: check<ListOffsetsResponse>(bytes); break;
        case 11: check<JoinGroupRequest>(bytes); break;
        case 12: check<JoinGroupResponse>(bytes); break;
        case 13: check<CommitRequest>(bytes); break;
        case 14: check<NackRequest>(bytes); break;
        case 15: check<NackResponse>(bytes); break;
        case 16: check<DescribeGroupRequest>(bytes); break;
        case 17: check<DescribeGroupResponse>(bytes); break;
        case 18: accepted([&] { decode_records(bytes); }); break;
        case 19: check<ListTopicsRequest>(bytes); break;
        default: check<TopicInfo>(bytes); break;
    }
    return 0;
}
