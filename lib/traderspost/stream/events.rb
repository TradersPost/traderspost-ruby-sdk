# frozen_string_literal: true

require 'json'
require 'time'

module TradersPost
  class Stream
    # Whose an event is. One of three, the members of the others being nil: a broker account (`connection_account_id`, `mode`, `broker_slug`,
    # `platform_broker_slug`), a market data feed (`source`) or your TradersPost account (`account_id`). A member this gem does not know is
    # in the message's `raw['context']`.
    StreamContext = Struct.new(:connection_account_id, :mode, :broker_slug, :platform_broker_slug, :source, :account_id, keyword_init: true)

    # Every message of the stream is one of these structs. All have `endpoint` (`:market`, `:trading` or `:events`) and `raw`, the message as the
    # server sent it (a Hash), so a field this gem does not know yet is still there. Decimals are Strings, as in the REST API.
    Hello = Struct.new(:endpoint, :ts, :session_id, :expires_at, :heartbeat_interval_ms, :limits, :accounts, :sources, :raw, keyword_init: true)
    Subscribed = Struct.new(:endpoint, :ts, :id, :subscription_id, :channels, :accounts, :sources, :rejected_symbols, :min_interval_ms, :raw, keyword_init: true)
    # A subscription the server ended has `subscription_id`. One that lost its accounts while it still waited to be sent has the
    # subscription's own `id` and no `subscription_id`.
    Unsubscribed = Struct.new(:endpoint, :ts, :id, :subscription_id, :raw, keyword_init: true)
    Modified = Struct.new(:endpoint, :ts, :id, :subscription_id, :raw, keyword_init: true)
    Reauthorized = Struct.new(:endpoint, :ts, :id, :expires_at, :raw, keyword_init: true)
    Pong = Struct.new(:endpoint, :ts, :id, :raw, keyword_init: true)
    # Every event ({Quote}, {Bar}, {OrderUpdate}, {PositionUpdate}, {Snapshot}, {StatusUpdate}, {AppEvent}, {AccessChanged}) has the same
    # envelope: `subscriptions` (the ids of the subscriptions it is for, empty when it is about the whole connection), `context` (a
    # {StreamContext}), `channel`, `event` (what happened, nil when the source does not name it, as for a quote, a bar and a position) and
    # `occurred_at` (a Time, nil when the source does not say when; `ts` is when the server sent the message).
    Quote = Struct.new(
      :endpoint, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :symbol, :asset_class, :bid, :ask, :last, :mark, :quoted_at, :status,
      :point_value, :min_move, :base_min_move, :account_conversion, :raw, keyword_init: true
    )
    # A candlestick bar, forming or closed, with the readers of a {TradersPost::Bar} (`time` is a Time, `volume` may be nil). It is the
    # whole bar: replace the one you hold with the same `time`. `closed` is false while it is forming, and a closed bar can be sent again,
    # corrected. `session` is `regular` or `extended` for stocks, `continuous` for every other market. Bars missed while disconnected are
    # not sent again: read them with `client.bars.list`.
    Bar = Struct.new(
      :endpoint, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :symbol, :timeframe, :session, :time, :open, :high, :low, :close,
      :volume, :closed, :raw, keyword_init: true
    ) do
      # What two states of one bar share. @api private
      def identity
        [context, symbol, timeframe, session, time, subscriptions]
      end
    end
    # `order` is a {TradersPost::Order} (nil when the message could not be read as one: see `raw`), `fill` the execution that
    # caused the change (a Hash, nil when it filled nothing).
    OrderUpdate = Struct.new(:endpoint, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :seq, :order, :fill, :raw, keyword_init: true)
    # A position change, not a full position: `closed` is true once the position is flat, and `average_entry_price` is nil when the broker gives none.
    PositionUpdate = Struct.new(
      :endpoint, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :seq,
      :symbol, :asset_class, :side, :quantity, :closed, :average_entry_price, :raw, keyword_init: true
    )
    # `items` are {TradersPost::Order}s for the `orders` channel and Hashes for `positions`. A large state comes in `parts`.
    Snapshot = Struct.new(
      :endpoint, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :seq, :as_of, :reason, :part, :parts, :items, :raw, keyword_init: true
    )
    # The connection behind a channel changed: `state` is `connecting`, `open`, `reconnecting` or `closed` (a String that can gain values), and
    # `reason` says why it is not `open`, nil while it is and when no reason is known. `context` says whose it is: a broker account, a market
    # data feed (`source`) or your TradersPost account (`account_id`). For the last it is the state of the app events (`channel` is `signals`,
    # `trades` ...): the events that happen while it is not `open` are not sent later, so read what you need from the REST API.
    StatusUpdate = Struct.new(:endpoint, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :state, :reason, :since, :raw, keyword_init: true)
    # The accounts the credential may stream changed: `added` and `removed` are Hashes, and `grant_version` is a hash to compare for equality
    # only. It is about the whole connection: `subscriptions` is empty and `context` nil.
    AccessChanged = Struct.new(
      :endpoint, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :added, :removed, :grant_version, :raw, keyword_init: true
    )
    # The server refused a command; the socket stays open. Branch on `code`.
    ErrorMessage = Struct.new(:endpoint, :ts, :id, :code, :message, :errors, :raw, keyword_init: true)
    Goodbye = Struct.new(:endpoint, :ts, :reason, :reconnect_after_ms, :raw, keyword_init: true)
    # What an {AppEvent} is about, as the ids to read it with from the REST API. A member this gem does not know is in the event's `data`.
    StreamSignal = Struct.new(:id, :webhook_id, keyword_init: true)
    StreamTrade = Struct.new(:id, :subscription_id, :strategy_id, :status, keyword_init: true)
    # `id` is that of the TradersPost account.
    StreamAnalytics = Struct.new(:id, keyword_init: true)
    # Something that happened on the TradersPost account, such as a signal received or a trade done. `type`, `channel` and `event` are
    # Strings that gain values over time. `signal` (a {StreamSignal}), `trade` (a {StreamTrade}) and `analytics` (a {StreamAnalytics}) say
    # what it is about, the ones of another type being nil; `data` is the Hash with String keys they are read from, so that of a type added
    # later is `event.data[event.type]`. `context.account_id` is the TradersPost account. Events are not replayed, and one can arrive twice:
    # drop a repeat by its `event_id`.
    AppEvent = Struct.new(
      :endpoint, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :type, :event_id, :signal, :trade, :analytics, :data, :raw,
      keyword_init: true
    )
    # A message type this version of the gem does not know, or a `bar` without its data. Never an error. When it is an event it has the
    # envelope of every event, with `data` as it came (a Hash); each member is nil when the message has none.
    Unknown = Struct.new(:endpoint, :type, :ts, :subscriptions, :context, :channel, :event, :occurred_at, :data, :raw, keyword_init: true)
    # Something the client did or noticed, in a plain sentence in `message` (never a ticket or a token). `kind` is one of:
    # - `:session_failed`: a new session (`POST /v1/streaming/sessions`) could not be opened; the client retries after a back-off;
    # - `:connect_failed`: the socket could not be opened (network, TLS, proxy) or the handshake was refused;
    # - `:renew_failed`: the session could not be renewed before it ends; the client tries again after at least 30 seconds, and reconnects if the session ends;
    # - `:silent`: nothing arrived for `silence_limit` seconds, so the socket is closed and a reconnect follows;
    # - `:no_endpoint`: the session has no address for an endpoint {Stream#subscribe} added, so that endpoint ends and the other goes on;
    # - `:reconnecting`: the client waits `wait` seconds and then connects again.
    # `wait` is the seconds before the next attempt and `attempt` its number, counted from 1 (the first reconnect after a connection that
    # stayed up is attempt 1, the next failed one 2, and so on); both are only set for `:reconnecting`.
    # `error` is what was raised, for `:session_failed`, `:renew_failed` and `:no_endpoint` (a {ConfigurationError}) and for the `:reconnecting` that follows a failure; its
    # `cause` is what a token provider raised.
    Notice = Struct.new(:endpoint, :kind, :message, :wait, :attempt, :error, keyword_init: true)
    # A socket ended. `action` is `:reconnect` (the client does it), `:stop` (idle with nothing subscribed) or
    # `:fatal` (access removed or a protocol error: the stream raises {StreamClosedError} next).
    Closed = Struct.new(:endpoint, :code, :reason, :action, keyword_init: true)

    # Turns one JSON message into its struct. Public for tests and for code that reads a recorded stream.
    module Parser
      module_function

      def parse(endpoint, text)
        raw = JSON.parse(text)
        return Unknown.new(endpoint: endpoint, type: nil, raw: raw) unless raw.is_a?(Hash) && raw['type'].is_a?(String)

        build(endpoint, raw['type'], raw)
      rescue JSON::ParserError
        Unknown.new(endpoint: endpoint, type: nil, raw: text)
      end

      def build(endpoint, type, raw)
        method = HANDLERS[type]
        return send(method, endpoint, raw) if method
        # by shape, not by type: a kind of event added to the API later is read too
        return app_event(endpoint, raw) if app_event?(raw)

        unknown(endpoint, raw)
      end

      def app_event?(raw)
        raw['data'].is_a?(Hash) && %w[event_id event channel].all? { |key| raw[key].is_a?(String) } &&
          raw['context'].is_a?(Hash) && raw['context']['account_id'].is_a?(String)
      end

      HANDLERS = {
        'hello' => :hello, 'subscribed' => :subscribed, 'unsubscribed' => :unsubscribed, 'modified' => :modified,
        'reauthorized' => :reauthorized, 'pong' => :pong, 'quote' => :quote, 'bar' => :bar, 'order' => :order, 'position' => :position,
        'snapshot' => :snapshot, 'status' => :status, 'access.changed' => :access_changed, 'error' => :error, 'goodbye' => :goodbye
      }.freeze

      def hello(endpoint, raw)
        Hello.new(endpoint: endpoint, ts: raw['ts'], session_id: raw['session_id'], expires_at: raw['expires_at'],
                  heartbeat_interval_ms: raw['heartbeat_interval_ms'], limits: raw['limits'], accounts: raw['accounts'] || [], sources: raw['sources'] || [], raw: raw)
      end

      def subscribed(endpoint, raw)
        Subscribed.new(endpoint: endpoint, ts: raw['ts'], id: raw['id'], subscription_id: raw['subscription_id'], channels: raw['channels'],
                       accounts: raw['accounts'] || [], sources: raw['sources'] || [], rejected_symbols: raw['rejected_symbols'] || [],
                       min_interval_ms: raw['min_interval_ms'], raw: raw)
      end

      def unsubscribed(endpoint, raw)
        Unsubscribed.new(endpoint: endpoint, ts: raw['ts'], id: raw['id'], subscription_id: raw['subscription_id'], raw: raw)
      end

      def modified(endpoint, raw)
        Modified.new(endpoint: endpoint, ts: raw['ts'], id: raw['id'], subscription_id: raw['subscription_id'], raw: raw)
      end

      def reauthorized(endpoint, raw)
        Reauthorized.new(endpoint: endpoint, ts: raw['ts'], id: raw['id'], expires_at: raw['expires_at'], raw: raw)
      end

      def pong(endpoint, raw)
        Pong.new(endpoint: endpoint, ts: raw['ts'], id: raw['id'], raw: raw)
      end

      def quote(endpoint, raw)
        data = named(raw, 'quote')
        Quote.new(**envelope(endpoint, raw), symbol: data['symbol'], asset_class: data['asset_class'], bid: data['bid'], ask: data['ask'], last: data['last'], mark: data['mark'],
                  quoted_at: time(data['quoted_at']), status: data['status'], point_value: data['point_value'],
                  min_move: data['min_move'], base_min_move: data['base_min_move'], account_conversion: data['account_conversion'], raw: raw)
      end

      def bar(endpoint, raw)
        data = named(raw, 'bar')
        opened = time(data['time'])
        texts = data.values_at('symbol', 'timeframe', 'session', 'open', 'high', 'low', 'close')
        unless opened && texts.all?(String) && [true, false].include?(data['closed'])
          return unknown(endpoint, raw)
        end

        Bar.new(**envelope(endpoint, raw), symbol: data['symbol'], timeframe: data['timeframe'], session: data['session'], time: opened, open: data['open'], high: data['high'],
                low: data['low'], close: data['close'], volume: data['volume'], closed: data['closed'], raw: raw)
      end

      def order(endpoint, raw)
        data = raw['data'].is_a?(Hash) ? raw['data'] : {}
        OrderUpdate.new(**envelope(endpoint, raw), seq: raw['seq'], order: model(data['order']), fill: data['fill'], raw: raw)
      end

      def position(endpoint, raw)
        data = named(raw, 'position')
        PositionUpdate.new(**envelope(endpoint, raw), seq: raw['seq'],
                           symbol: data['symbol'], asset_class: data['asset_class'], side: data['side'], quantity: data['quantity'],
                           closed: data['closed'], average_entry_price: data['average_entry_price'], raw: raw)
      end

      def snapshot(endpoint, raw)
        data = raw['data'].is_a?(Hash) ? raw['data'] : {}
        items = Array(data[raw['channel']]).map { |item| raw['channel'] == 'orders' ? model(item) : item }
        Snapshot.new(**envelope(endpoint, raw), seq: raw['seq'], as_of: raw['as_of'], reason: raw['reason'], part: raw['part'], parts: raw['parts'],
                     items: items, raw: raw)
      end

      def status(endpoint, raw)
        data = named(raw, 'status')
        StatusUpdate.new(**envelope(endpoint, raw), state: data['state'], reason: data['reason'], since: data['since'], raw: raw)
      end

      def access_changed(endpoint, raw)
        data = named(raw, 'access')
        AccessChanged.new(**envelope(endpoint, raw), context: context(raw), added: data['added'] || [], removed: data['removed'] || [],
                          grant_version: data['grant_version'], raw: raw)
      end

      def app_event(endpoint, raw)
        AppEvent.new(**envelope(endpoint, raw), type: raw['type'], event_id: raw['event_id'], signal: members(StreamSignal, raw['data']['signal']),
                     trade: members(StreamTrade, raw['data']['trade']), analytics: members(StreamAnalytics, raw['data']['analytics']),
                     data: raw['data'], raw: raw)
      end

      def unknown(endpoint, raw)
        Unknown.new(**envelope(endpoint, raw), type: raw['type'], subscriptions: raw['subscriptions'], context: context(raw), data: raw['data'], raw: raw)
      end

      def error(endpoint, raw)
        ErrorMessage.new(endpoint: endpoint, ts: raw['ts'], id: raw['id'], code: raw['code'], message: raw['message'], errors: raw['errors'] || [], raw: raw)
      end

      def goodbye(endpoint, raw)
        Goodbye.new(endpoint: endpoint, ts: raw['ts'], reason: raw['reason'], reconnect_after_ms: raw['reconnect_after_ms'], raw: raw)
      end

      # What every event has.
      def envelope(endpoint, raw)
        { endpoint: endpoint, ts: raw['ts'], subscriptions: raw['subscriptions'] || [], context: context(raw) || StreamContext.new,
          channel: raw['channel'], event: raw['event'], occurred_at: time(raw['occurred_at']) }
      end

      # Whose the event is; nil when it names nobody.
      def context(raw) = members(StreamContext, raw['context'])

      # A `struct` of the members `object` has of it; nil when it is not a Hash.
      def members(struct, object)
        struct.new(**struct.members.to_h { |name| [name, object[name.to_s]] }) if object.is_a?(Hash)
      end

      # The object `name` of the `data` of an event; empty when there is none.
      def named(raw, name)
        object = raw['data'][name] if raw['data'].is_a?(Hash)
        object.is_a?(Hash) ? object : {}
      end

      # A time as REST gives it; nil when there is none or it cannot be read.
      def time(value)
        Time.iso8601(value) if value.is_a?(String)
      rescue ArgumentError
        nil
      end

      # The REST model of an order, read leniently; nil when the object is not one the model can hold.
      def model(data)
        return nil unless data.is_a?(Hash)

        TradersPost::Order.build_from_hash(JSON.parse(JSON.generate(data), symbolize_names: true))
      rescue StandardError
        nil
      end
    end
  end
end
