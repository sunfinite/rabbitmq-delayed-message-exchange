%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%%  Copyright (c) 2007-2020 VMware, Inc. or its affiliates.  All rights reserved.
%%

-module(rabbit_exchange_type_delayed_message).

-rabbit_boot_step(
   {?MODULE,
    [{description, "exchange type x-delayed-message: registry"},
     {mfa,         {rabbit_registry, register,
                    [exchange, <<"x-delayed-message">>, ?MODULE]}},
     {cleanup, {rabbit_registry, unregister,
                [exchange, <<"x-delayed-message">>]}},
     {requires,    rabbit_registry},
     {enables,     recovery}]}).

-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("rabbit_common/include/rabbit_framing.hrl").
-include_lib("kernel/include/logger.hrl").

-behaviour(rabbit_exchange_type).

-import(rabbit_misc, [table_lookup/2]).
-import(rabbit_delayed_message_utils, [get_delay/1]).

-export([description/0, serialise_events/0, route/3]).
-export([validate/1, validate_binding/2,
         create/2, delete/2, policy_changed/2,
         add_binding/3, remove_bindings/3, assert_args_equivalence/2]).
-export([info/1, info/2]).
-export([internal_topic_exchange_name/1, is_topic_type/1,
         ensure_internal_topic_exchange/1]).

-define(EXCHANGE(Ex), (exchange_module(Ex))).
-define(ERL_MAX_T, 4294967295). %% Max timer delay, per Erlang docs.

%%----------------------------------------------------------------------------

description() ->
    [{name, <<"x-delayed-message">>},
     {description, <<"Delayed Message Exchange.">>}].

route(X = #exchange{name = Name},
      Message,
      Opts) ->
    case delay_message(X, Message) of
        nodelay ->
            %% route the message using proxy module
            case ?EXCHANGE(X) of
                rabbit_exchange_type_direct ->
                    RKs = mc:routing_keys(Message),
                    %% Exchange type x-delayed-message routes via "direct exchange routing v1"
                    %% even when feature flag direct_exchange_routing_v2 is enabled because
                    %% table rabbit_index_route only stores bindings whose source exchange
                    %% is of type direct exchange.
                    rabbit_router:match_routing_key(Name, RKs);
                rabbit_exchange_type_topic ->
                    %% Route via the internal topic exchange so the
                    %% Khepri topic trie projection is used.
                    %% See https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/discussions/327
                    InternalName = internal_topic_exchange_name(Name),
                    rabbit_exchange_type_topic:route(
                      X#exchange{name = InternalName}, Message, Opts);
                Mod ->
                    Mod:route(X, Message, Opts)
            end;
        _ ->
            []
    end.

validate(#exchange{arguments = Args} = X) ->
    case table_lookup(Args, <<"x-delayed-type">>) of
        {_ArgType, <<"x-delayed-message">>} ->
            rabbit_misc:protocol_error(precondition_failed,
                                       "Invalid argument, "
                                       "'x-delayed-message' can't be used "
                                       "for 'x-delayed-type'",
                                       []);
        {_ArgType, Type} when is_binary(Type) ->
            rabbit_exchange:check_type(Type),
            ?EXCHANGE(X):validate(X);
        _ ->
            rabbit_misc:protocol_error(precondition_failed,
                                       "Invalid argument, "
                                       "'x-delayed-type' must be "
                                       "an existing exchange type",
                                       [])
    end.

validate_binding(X, B) ->
    ?EXCHANGE(X):validate_binding(X, B).
create(Serial, X) ->
    ?EXCHANGE(X):create(Serial, X).
delete(Serial, X = #exchange{name = Name}) ->
    case is_topic_type(X) of
        true ->
            InternalName = internal_topic_exchange_name(Name),
            ok = rabbit_khepri:delete(
                   rabbit_db_exchange:khepri_exchange_path(InternalName));
        false ->
            ok
    end,
    ?EXCHANGE(X):delete(Serial, X).
policy_changed(X1, X2) ->
    ?EXCHANGE(X1):policy_changed(X1, X2).
add_binding(Serial, X = #exchange{name = Name}, B) ->
    case is_topic_type(X) of
        true ->
            ensure_internal_topic_exchange(X),
            ok = khepri_put_binding(Name, B);
        false ->
            ok
    end,
    ?EXCHANGE(X):add_binding(Serial, X, B).
remove_bindings(Serial, X = #exchange{name = Name}, Bs) ->
    case is_topic_type(X) of
        true ->
            [ok = khepri_delete_binding(Name, B) || B <- Bs];
        false ->
            ok
    end,
    ?EXCHANGE(X):remove_bindings(Serial, X, Bs).
assert_args_equivalence(X, Args) ->
    ?EXCHANGE(X):assert_args_equivalence(X, Args).
serialise_events() -> false.

info(Exchange) ->
    info(Exchange, [messages_delayed]).

info(Exchange, Items) ->
    case lists:member(messages_delayed, Items) of
        false -> [];
        true  ->
            [{messages_delayed,
              rabbit_delayed_message:messages_delayed(Exchange)}]
    end.


%%----------------------------------------------------------------------------

delay_message(Exchange, Message) ->
    case get_delay(Message) of
        {ok, Delay} when Delay > 0, Delay =< ?ERL_MAX_T ->
            rabbit_delayed_message:delay_message(Exchange, Message, Delay);
        _ ->
            nodelay
    end.

%% assumes the type is set in the args and that validate/1 did its job
exchange_module(Ex) ->
    T = rabbit_registry:binary_to_type(exchange_type(Ex)),
    {ok, M} = rabbit_registry:lookup_module(exchange, T),
    M.

exchange_type(#exchange{arguments = Args}) ->
    case table_lookup(Args, <<"x-delayed-type">>) of
        {_ArgType, Type} -> Type;
        _ -> error
    end.

%%----------------------------------------------------------------------------
%% Internal topic exchange helpers
%%----------------------------------------------------------------------------

%% @doc Returns the name of the internal topic exchange used for topic
%% routing under Khepri. The Khepri topic trie projection only fires
%% for exchanges with type=topic, so we create a real topic exchange
%% and mirror bindings to it.
-spec internal_topic_exchange_name(rabbit_exchange:name()) ->
    rabbit_exchange:name().
internal_topic_exchange_name(#resource{virtual_host = VHost, name = Name}) ->
    rabbit_misc:r(VHost, exchange,
                  <<"x-delayed-topic-internal:", Name/binary>>).

-spec is_topic_type(#exchange{}) -> boolean().
is_topic_type(#exchange{arguments = Args}) ->
    case table_lookup(Args, <<"x-delayed-type">>) of
        {_ArgType, <<"topic">>} -> true;
        _                      -> false
    end.

ensure_internal_topic_exchange(#exchange{name = Name, durable = Durable}) ->
    InternalName = internal_topic_exchange_name(Name),
    case rabbit_exchange:declare(
           InternalName, topic, Durable, false, true, [], <<"dmx-internal">>) of
        {ok, _} -> ok;
        {error, timeout} ->
            ?LOG_WARNING("Delayed message exchange: "
                         "timeout declaring internal topic exchange ~s",
                         [rabbit_misc:rs(InternalName)])
    end.

%% Write a binding directly to the internal topic exchange's Khepri
%% route path, triggering the topic trie projection without creating
%% a customer-visible duplicate binding.
khepri_put_binding(XName, B) ->
    InternalB = B#binding{source = internal_topic_exchange_name(XName)},
    Path = rabbit_db_binding:khepri_route_path(InternalB),
    case rabbit_khepri:transaction(
           fun() ->
                   Set0 = case khepri_tx:get(Path) of
                              {ok, S} -> S;
                              _       -> sets:new([{version, 2}])
                          end,
                   ok = khepri_tx:put(Path, sets:add_element(InternalB, Set0))
           end, rw) of
        ok    -> ok;
        Error -> Error
    end.

khepri_delete_binding(XName, B) ->
    InternalB = B#binding{source = internal_topic_exchange_name(XName)},
    Path = rabbit_db_binding:khepri_route_path(InternalB),
    case rabbit_khepri:transaction(
           fun() ->
                   case khepri_tx:get(Path) of
                       {ok, Set0} ->
                           Set = sets:del_element(InternalB, Set0),
                           case sets:is_empty(Set) of
                               true  -> ok = khepri_tx:delete(Path);
                               false -> ok = khepri_tx:put(Path, Set)
                           end;
                       _ ->
                           ok
                   end
           end, rw) of
        ok    -> ok;
        Error -> Error
    end.
