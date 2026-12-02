#include "../../src/core/template/engine_stages.hpp"

using namespace gsync::stages;
struct Frame { int value = 0; };
ErrorCode first(Frame& frame) { frame.value = frame.value * 10 + 1; return EC_Ok; }
ErrorCode fail(Frame& frame) { frame.value = frame.value * 10 + 2; return EC_Fail; }
ErrorCode last(Frame& frame) { frame.value = frame.value * 10 + 3; return EC_Ok; }
using TestRegistry = Registry<Engine<7, int, StageList<Handler<Connect::Validate, first>,
    Handler<Connect::Validate, fail>, Handler<Connect::Validate, last>>>>;
static_assert(std::is_same_v<Option<7, TestRegistry>, int>);
static_assert(std::is_void_v<Option<8, TestRegistry>>);
struct UdpEngine { using socket_type = int; };
struct RelayEngine { using socket_type = long; };
struct OtherEngine { using socket_type = int; };
struct TestState { int visits = 0; };
using Description = Engine<7, int, StageList<>, EngineTypes<UdpEngine, RelayEngine>, TestState>;
using Selection = EngineSelection<UdpEngine, Description>;
using DefaultSelection = EngineSelection<UdpEngine, Lookup<8, TestRegistry>::type>;
static_assert(std::is_same_v<DefaultSelection, EngineStart<UdpEngine>>);
static_assert(std::is_same_v<Description::state_type, TestState>);
static_assert(!std::is_constructible_v<Selection, EngineStart<OtherEngine>>);
static_assert(!std::is_constructible_v<EngineStart<UdpEngine>, std::shared_ptr<long>>);
static_assert(!std::is_constructible_v<DefaultSelection, EngineStart<RelayEngine>>);

inline constexpr auto count_visit = [](auto& frame) -> ErrorCode {
    ++frame.visits;
    return EC_Ok;
};

int main() {
    Frame frame;
    if (run<Connect::Validate, 7, TestRegistry>(frame) != EC_Fail || frame.value != 12) return 1;
    if (run<Connect::Cleanup, 7, TestRegistry>(frame) != EC_Ok) return 2;
    if (run<Connect::Validate, 8, TestRegistry>(frame) != EC_Ok) return 3;

    TestState state;
    if (run<Connect::Validate>(StageList<Handler<Connect::Validate, count_visit>>{}, state) != EC_Ok ||
        state.visits != 1) return 4;
    const auto select = []<class T>(const EngineStart<T>& selected) {
        if constexpr (std::is_same_v<T, UdpEngine>)
            return selected.socket ? *selected.socket : 0;
        else
            return static_cast<int>(*selected.socket);
    };
    if (visit_engine_start(DefaultSelection{}, select) != 0) return 5;

    Selection selection;
    if (visit_engine_start(selection, select) != 0) return 6;
    selection = EngineStart<UdpEngine>{std::make_shared<int>(2)};
    if (visit_engine_start(selection, select) != 2) return 7;
    selection = EngineStart<RelayEngine>{std::make_shared<long>(4)};
    if (visit_engine_start(selection, select) != 4) return 8;
    return 0;
}
