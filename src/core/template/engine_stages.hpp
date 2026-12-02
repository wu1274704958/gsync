#pragma once

#include <variant>
#include <tuple>
#include <type_traits>
#include <utility>
#include "gsync/core/types.h"
#include "gsync/core/server.h"
#include <memory>

struct ServerEntry;

namespace gsync::stages {

enum class Connect { Validate, BeforeEngine, InitEngine, BeforeConnect, Registered, Authenticated, Cleanup };
enum class Server { Validate, BeforeEngine, InitEngine, Reuse, Started, Authenticate, Accepted, Cleanup };

struct ServerStart {
    GSY_BaseServerContext* context;
    std::shared_ptr<ServerEntry> server;
};

template<auto Stage, auto Function> struct Handler {
    static constexpr auto stage = Stage;
    static constexpr auto function = Function;
};
template<class... Handlers> struct StageList {};
struct EmptyState {};
template<class... Types> struct EngineTypes {};
template<class Engine> struct EngineStart {
    using engine_type = Engine;
    std::shared_ptr<typename Engine::socket_type> socket;
};
template<GSY_EngineId Id, class Option, class Stages, class Implementations = EngineTypes<>, class State = EmptyState> struct Engine {
    static constexpr GSY_EngineId id = Id;
    using option_type = Option;
    using stages = Stages;
    using implementations = Implementations;
    using state_type = State;
};
template<class... Engines> struct Registry {
    static consteval bool unique_ids() {
        constexpr GSY_EngineId ids[] = {0, Engines::id...};
        for (size_t i = 1; i < sizeof...(Engines) + 1; ++i)
            for (size_t j = i + 1; j < sizeof...(Engines) + 1; ++j)
                if (ids[i] == ids[j]) return false;
        return true;
    }
    static_assert(unique_ids(), "engine IDs must be unique");
};

template<GSY_EngineId Id, class Registry> struct Lookup;
template<GSY_EngineId Id> struct Lookup<Id, Registry<>> { using type = Engine<Id, void, StageList<>>; };
template<GSY_EngineId Id, class First, class... Rest>
struct Lookup<Id, Registry<First, Rest...>> {
    using type = std::conditional_t<Id == First::id, First, typename Lookup<Id, Registry<Rest...>>::type>;
};
template<GSY_EngineId Id, class Registry>
using Option = typename Lookup<Id, Registry>::type::option_type;

template<class Primary, class Implementations> struct EngineStartType;
template<class Primary>
struct EngineStartType<Primary, EngineTypes<>> { using type = EngineStart<Primary>; };
template<class Primary>
struct EngineStartType<Primary, EngineTypes<Primary>> { using type = EngineStart<Primary>; };
template<class Primary, class Second, class... Others>
struct EngineStartType<Primary, EngineTypes<Primary, Second, Others...>> {
    using type = std::variant<EngineStart<Primary>, EngineStart<Second>, EngineStart<Others>...>;
};
template<class Primary, class Description>
using EngineSelection = typename EngineStartType<Primary, typename Description::implementations>::type;

template<class Selection, class Start>
decltype(auto) visit_engine_start(const Selection& selection, Start&& start) {
    if constexpr (requires { typename Selection::engine_type; })
        return std::forward<Start>(start)(selection);
    else
        return std::visit(std::forward<Start>(start), selection);
}

template<auto Stage, class Frame, class... Handlers>
ErrorCode run(StageList<Handlers...>, Frame& frame) {
    ErrorCode result = EC_Ok;
    auto invoke = [&]<class H>() {
        if constexpr (H::stage == Stage) {
            static_assert(std::is_invocable_r_v<ErrorCode, decltype(H::function), Frame&>, "invalid stage handler signature");
            if (result == EC_Ok) result = H::function(frame);
        }
    };
    (invoke.template operator()<Handlers>(), ...);
    return result;
}
template<auto Stage, GSY_EngineId Id, class Registry, class Frame>
ErrorCode run(Frame& frame) {
    return run<Stage>(typename Lookup<Id, Registry>::type::stages{}, frame);
}
}
