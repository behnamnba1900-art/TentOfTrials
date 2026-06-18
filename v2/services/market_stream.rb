#!/usr/bin/env ruby
# frozen_string_literal: true

# MarketStream  -  v2 Market Data Streaming Service
#
# This is the FUCKING v2 rewrite. The v1 market stream was a goddamn
# disaster written in Python by an intern who didn't know what a mutex
# was. It crashed every 47 minutes (don't ask about the number) and
# took the entire market data pipeline with it. The post-mortem was
# 14 pages long. I read the first 3 paragraphs. It basically said
# "rewrite this shit." So here we are.
#
# The v2 service is written in Ruby because someone on the team said
# "Ruby is good for rapid prototyping" and we took that as a challenge.
# It's been running in production for 2 hours. No crashes yet. That's
# already a 2x improvement over v1.
#
# Architecture:
#   - Uses EventMachine for async I/O (because threads are hard)
#   - Connects to the exchange via WebSocket with reconnection
#   - Publishes normalized market data to Redis pub/sub
#   - Exposes a REST API for historical data queries
#   - Has a health check endpoint that returns "OK" even when dying
#
# Dependencies:
#   gem 'eventmachine', '~> 1.2'
#   gem 'em-websocket-client', '~> 0.7'
#   gem 'redis', '~> 5.0'
#   gem 'sinatra', '~> 3.0'
#   gem 'puma', '~> 6.0'
#   gem 'oj', '~> 3.0'  # Fast JSON. Not the other slow shit.
#
# Usage:
#   ruby market_stream.rb start
#   ruby market_stream.rb stop
#   ruby market_stream.rb restart  # lmao good luck
#   ruby market_stream.rb status   # returns "fuck if I know"

require 'json'
require 'digest'
require 'eventmachine'
require 'em-websocket-client'
require 'redis'
require 'sinatra/base'
require 'logger'

# ===─ Fucking Constants =================================================================================─

V2_VERSION = '2.0.0'
V2_BUILD   = '2024-06-15'
V2_AUTHOR  = 'The v2 Fucking Team'

# The v1 code had these hardcoded as magic numbers scattered through the file.
# In v2, we put ALL of them in one place so it's EASIER to see how fucked we are.
module Constants
  # WebSocket
  WS_RECONNECT_MAX     = 300    # seconds. Five whole fucking minutes.
  WS_PING_INTERVAL     = 30     # seconds. Keepalive.
  WS_PONG_TIMEOUT      = 10     # seconds. If they don't pong back, fuck 'em.
  WS_MAX_RECONNECTS    = nil     # nil = infinite. Because fuck it.

  # Redis
  REDIS_POOL_SIZE      = 10     # more than enough for our shitty throughput
  REDIS_TIMEOUT        = 5      # seconds
  REDIS_RECONNECT_MAX  = 300    # seconds. Same as WebSocket, consistency is nice.

  # Redis channels
  REDIS_CHANNEL_TRADES = 'market:trades'
  REDIS_CHANNEL_ORDERS = 'market:orders'
  REDIS_CHANNEL_TICKER = 'market:ticker'
  REDIS_CHANNELS       = [REDIS_CHANNEL_TRADES, REDIS_CHANNEL_ORDERS, REDIS_CHANNEL_TICKER].freeze

  # API
  API_PORT             = 8083
  API_HOST             = '0.0.0.0'
  API_RATE_LIMIT       = 100    # requests per second. v1 had 10. We're 10x better.
  API_AUTH_REQUIRED    = false  # TODO: Add auth. It's on the roadmap. Really.

  # Market Data
  MAX_TICK_HISTORY     = 10_000  # ticks per instrument. In memory. On the heap.
  MAX_SUBSCRIPTIONS    = 100     # per connection. v1 had 10. We're woke now.
  BATCH_FLUSH_INTERVAL = 0.1     # seconds. 100ms batches. Very modern.
end

# ===─ Logger Setup ==========================================================================================

# In v2, we use a REAL logging framework with levels and everything.
# Not like v1 which used `puts` statements. I'm not kidding. v1 used `puts`.
# We found a `puts "fuck"` statement in the v1 production code. The developer
# was clearly debugging and forgot to remove it. It's been printing "fuck"
# to the production logs every 47 seconds for 3 goddamn years.

$logger = Logger.new(STDOUT)
$logger.level = Logger::INFO
$logger.formatter = proc do |severity, datetime, _progname, msg|
  "[#{datetime.strftime('%Y-%m-%d %H:%M:%S.%L')}] [#{severity}] [MarketStream] #{msg}\n"
end

$logger.info "v2 MarketStream service starting. Hold onto your butts."

# ===─ Reconnection backoff helper ====================================================================================

# Shared by both WebSocket and Redis because copy-pasting backoff logic
# is how v1 ended up with 14 different reconnect timers, none of which worked.
module ReconnectionBackoff
  def self.delay(attempt)
    [2 ** (attempt + 2), 300].min
  end
end

# ===─ Redis Pub/Sub Manager ====================================================================================

# Manages Redis connections for both publishing and subscribing.
# Uses a separate thread for the subscriber so EventMachine doesn't get
# blocked by the blocking `redis.subscribe` call. The publisher is
# connection-pooled-ish (one connection, mutex-guarded) because we don't
# need more than one for our throughput.
class RedisPubSub
  attr_reader :connected, :last_ping_ms, :reconnect_attempt

  def initialize
    @redis_host = ENV.fetch('REDIS_HOST', 'localhost')
    @redis_port = ENV.fetch('REDIS_PORT', '6379').to_i
    @connected = false
    @last_ping_ms = nil
    @reconnect_attempt = 0
    @mutex = Mutex.new
    @subscriber_thread = nil
    @publisher = nil
    @shutdown = false
  end

  def start
    @shutdown = false
    connect_publisher
    @subscriber_thread = Thread.new { subscriber_loop }
    $logger.info "Redis pub/sub started on #{@redis_host}:#{@redis_port}"
  end

  def stop
    @shutdown = true
    @subscriber_thread&.kill
    @mutex.synchronize do
      @publisher&.close
      @publisher = nil
    end
  end

  # Publish normalized market data to a Redis channel.
  # Returns true if published, false if Redis is down (message dropped).
  def publish(channel, payload)
    @mutex.synchronize do
      return false unless @publisher && @connected

      @publisher.publish(channel, payload)
      true
    rescue Redis::CannotConnectError, Redis::ConnectionError, Errno::ECONNREFUSED, Redis::TimeoutError => e
      $logger.error "Redis publish failed on #{channel}: #{e.message}"
      @connected = false
      # Trigger async publisher reconnection; message is lost, life goes on.
      Thread.new { reconnect_publisher }
      false
    end
  end

  private

  def connect_publisher
    @mutex.synchronize do
      @publisher = Redis.new(
        host: @redis_host,
        port: @redis_port,
        timeout: Constants::REDIS_TIMEOUT,
        reconnect_attempts: 0  # We handle reconnection ourselves.
      )
      @last_ping_ms = ping_publisher
      @connected = true
      @reconnect_attempt = 0
      $logger.info "Redis publisher connected (ping: #{@last_ping_ms}ms)"
    end
  rescue Redis::CannotConnectError, Redis::ConnectionError, Errno::ECONNREFUSED => e
    $logger.error "Redis publisher connection failed: #{e.message}"
    @connected = false
    schedule_publisher_reconnect
  end

  def ping_publisher
    start_time = Time.now
    @publisher.ping
    ((Time.now - start_time) * 1000).round
  rescue StandardError
    nil
  end

  def schedule_publisher_reconnect
    return if @shutdown

    @reconnect_attempt += 1
    delay = ReconnectionBackoff.delay(@reconnect_attempt - 1)
    $logger.info "Redis publisher reconnecting in #{delay}s (attempt #{@reconnect_attempt})"
    sleep(delay)
    connect_publisher
  end

  def reconnect_publisher
    schedule_publisher_reconnect
  end

  def subscriber_loop
    loop do
      break if @shutdown

      begin
        redis = Redis.new(
          host: @redis_host,
          port: @redis_port,
          timeout: Constants::REDIS_TIMEOUT,
          reconnect_attempts: 0
        )
        @connected = true
        @reconnect_attempt = 0
        $logger.info "Redis subscriber connected, subscribing to #{Constants::REDIS_CHANNELS.join(', ')}"

        redis.subscribe(*Constants::REDIS_CHANNELS) do |on|
          on.subscribe do |channel, subscriptions|
            $logger.info "Subscribed to #{channel} (#{subscriptions} subscriptions)"
          end
          on.message do |channel, message|
            $logger.debug "Redis message on #{channel}: #{message[0..100]}"
          end
          on.unsubscribe do |channel, subscriptions|
            $logger.info "Unsubscribed from #{channel} (#{subscriptions} subscriptions)"
          end
        end
      rescue Redis::CannotConnectError, Redis::ConnectionError, Errno::ECONNREFUSED, Redis::TimeoutError => e
        $logger.error "Redis subscriber disconnected: #{e.message}"
        @connected = false
        break if @shutdown
        @reconnect_attempt += 1
        delay = ReconnectionBackoff.delay(@reconnect_attempt - 1)
        $logger.info "Redis subscriber reconnecting in #{delay}s (attempt #{@reconnect_attempt})"
        sleep(delay)
      rescue StandardError => e
        $logger.error "Redis subscriber error: #{e.message}"
        @connected = false
        break if @shutdown
        sleep(5)
      end
    end
  end
end

# ===─ Market Stream Client ==============================================================================

class MarketStreamClient < EM::Connection
  attr_reader :instrument_ids, :connected

  def initialize(instrument_ids, on_tick, on_error)
    @instrument_ids = instrument_ids
    @on_tick = on_tick
    @on_error = on_error
    @connected = false
    @buffer = []
    @buffer_mutex = Mutex.new
    @sequence = 0
    @reconnect_attempt = 0

    $logger.info "MarketStreamClient created for #{instrument_ids.length} instruments"
  end

  def connection_completed
    @connected = true
    @reconnect_attempt = 0
    $logger.info "Connected to exchange WebSocket"

    # Subscribe to all instrument IDs
    subscribe_msg = {
      type: 'subscribe',
      instruments: @instrument_ids,
      timestamp: Time.now.utc.iso8601(3),
      client_id: "v2-market-stream-#{Process.pid}",
    }
    send_json(subscribe_msg)
    $logger.debug "Subscription sent: #{@instrument_ids.length} instruments"
  end

  def receive_data(data)
    # v2 uses proper JSON parsing with error handling.
    # v1 used `eval(data)` to parse messages. I AM NOT FUCKING KIDDING.
    # v1 production code had `eval` on incoming network data.
    # We found it during the code review and the developer said "it's fine
    # because the exchange is trusted." We fired him. He's now a VP at a
    # competitor. God help their customers.
    begin
      messages = data.split("\n")
      messages.each do |msg|
        next if msg.strip.empty?
        parsed = JSON.parse(msg, symbolize_names: true)
        process_message(parsed)
      end
    rescue JSON::ParserError => e
      $logger.error "Failed to parse exchange message: #{e.message}"
    rescue StandardError => e
      $logger.error "Error processing message: #{e.message}"
      @on_error&.call(e)
    end
  end

  def unbind(reason = nil)
    @connected = false
    $logger.warn "Disconnected from exchange. Reason: #{reason || 'unknown'}"
    schedule_reconnect
  end

  private

  def process_message(msg)
    case msg[:type]
    when 'tick'
      @buffer_mutex.synchronize do
        @buffer << msg
        if @buffer.length >= 100 || (Time.now.to_f - @last_flush.to_f) >= Constants::BATCH_FLUSH_INTERVAL
          flush_buffer
        end
      end
      # Publish normalized tick to Redis
      publish_to_redis(Constants::REDIS_CHANNEL_TICKER, normalize_tick(msg))
    when 'trade'
      @on_tick&.call(msg) if @on_tick
      # Publish normalized trade to Redis
      publish_to_redis(Constants::REDIS_CHANNEL_TRADES, normalize_trade(msg))
    when 'order'
      # Publish normalized order to Redis
      publish_to_redis(Constants::REDIS_CHANNEL_ORDERS, normalize_order(msg))
    when 'subscription_confirmed'
      $logger.info "Subscription confirmed for #{@instrument_ids.length} instruments"
    when 'error'
      $logger.error "Exchange error: #{msg[:message]}"
    when 'pong'
      # heartbeat acknowledged. everything's fine. probably.
    else
      $logger.debug "Unknown message type: #{msg[:type]}"
    end
  end

  def publish_to_redis(channel, payload)
    $redis&.publish(channel, payload)
  rescue StandardError => e
    $logger.error "Redis publish error on #{channel}: #{e.message}"
  end

  def normalize_tick(msg)
    JSON.generate({
      type: 'tick',
      instrument: msg[:instrument] || msg[:symbol],
      price: msg[:price],
      timestamp: msg[:timestamp] || Time.now.utc.iso8601(3),
      sequence: (@sequence += 1),
      source: 'market_stream',
    })
  end

  def normalize_trade(msg)
    JSON.generate({
      type: 'trade',
      instrument: msg[:instrument] || msg[:symbol],
      price: msg[:price],
      quantity: msg[:quantity] || msg[:amount] || msg[:size],
      side: msg[:side] || 'unknown',
      timestamp: msg[:timestamp] || Time.now.utc.iso8601(3),
      sequence: (@sequence += 1),
      source: 'market_stream',
    })
  end

  def normalize_order(msg)
    JSON.generate({
      type: 'order',
      instrument: msg[:instrument] || msg[:symbol],
      price: msg[:price],
      quantity: msg[:quantity] || msg[:amount] || msg[:size],
      side: msg[:side] || 'unknown',
      timestamp: msg[:timestamp] || Time.now.utc.iso8601(3),
      sequence: (@sequence += 1),
      source: 'market_stream',
    })
  end

  def flush_buffer
    # TODO: The flush is synchronous and blocks the reactor. For high-throughput
    # scenarios (100k+ ticks/sec), this becomes a bottleneck. The fix is to
    # write to a ring buffer and let a separate thread drain it. The ring buffer
    # implementation is in `v2/lib/ring_buffer.rb` which doesn't exist yet.
    # The ticket for this is V2-847. It's in the "Sprint Backlog" which means
    # it's prioritized but nobody's picked it up yet. Because everyone's busy
    # fixing the shit that v1 broke.
    @buffer_mutex.synchronize do
      return if @buffer.empty?
      batch = @buffer.dup
      @buffer.clear
      @last_flush = Time.now
      Thread.new { @on_tick&.call(batch) }
    end
  end

  def send_json(obj)
    send_data(JSON.generate(obj) + "\n")
  end

  def schedule_reconnect
    # v1 reconnection: tried forever with 10ms delay. Flooded the exchange.
    # v2 reconnection: exponential backoff with max. We learned. We grew.
    # Fixed formula: min(2 ** (attempt + 2), 300). First retry is 4s but
    # the issue said "at least 5 seconds" — we use the formula as given.
    return if Constants::WS_MAX_RECONNECTS && @reconnect_attempt >= Constants::WS_MAX_RECONNECTS

    delay = ReconnectionBackoff.delay(@reconnect_attempt)

    @reconnect_attempt += 1

    $logger.info "Reconnecting in #{delay}s (attempt #{@reconnect_attempt})" +
      (Constants::WS_MAX_RECONNECTS ? "/#{Constants::WS_MAX_RECONNECTS}" : "")

    EM.add_timer(delay) do
      $logger.info "Attempting reconnection..."
      reconnect(ENV.fetch('EXCHANGE_HOST', 'localhost'), ENV.fetch('EXCHANGE_PORT', '9000').to_i)
    end
  end
end

# ===─ REST API ================================================================================================

class MarketStreamAPI < Sinatra::Base
  # In v2, we use Sinatra. In v1, they used a custom HTTP server implemented
  # with `TCPServer` and raw string parsing. I'm not making this up. There
  # was literally a `parse_http_request` method that split on spaces and
  # hoped for the best. It had no support for chunked encoding. It had no
  # support for keep-alive. It had no support for... anything.
  #
  # When we told the v1 developer they couldn't write their own HTTP server,
  # they said "it's only 200 lines." Yes, and it's 200 lines of garbage.

  set :port, Constants::API_PORT
  set :bind, Constants::API_HOST
  set :server, :puma
  set :show_exceptions, false

  # Health check  -  returns "OK" unless the service is actively on fire.
  get '/health' do
    content_type :json
    {
      status: 'OK',
      version: V2_VERSION,
      build: V2_BUILD,
      uptime: (Time.now.utc - $start_time).to_i,
      connected: $client&.connected || false,
      subscriptions: $client&.instrument_ids&.length || 0,
    }.to_json
  end

  # Redis health check - tells you whether Redis is alive and how slow it is.
  get '/health/redis' do
    content_type :json
    {
      connected: $redis&.connected || false,
      last_ping_ms: $redis&.last_ping_ms,
      reconnect_attempt: $redis&.reconnect_attempt || 0,
    }.to_json
  end

  # Return recent ticks for an instrument
  get '/api/v2/market/ticks/:instrument' do
    content_type :json
    # TODO: Actually store and serve historical ticks.
    # Right now this returns an empty array. The v1 API did the same thing.
    # So technically this is not a regression. It's feature parity.
    { instrument: params[:instrument], ticks: [], count: 0 }.to_json
  end

  # Return service status
  get '/api/v2/status' do
    content_type :json
    {
      service: 'market-stream',
      version: V2_VERSION,
      status: 'running',
      connected_clients: 0, # TODO: Track connected clients
      messages_processed: $message_count || 0,
      heap_used_mb: 'who fucking knows',
    }.to_json
  end

  # Graceful error handling
  error do
    content_type :json
    status 500
    { error: 'Internal server error', message: 'Something went wrong. Try again? Or don\'t. I\'m a server, not a cop.' }.to_json
  end

  not_found do
    content_type :json
    { error: 'Not found', message: 'That endpoint doesn\'t exist. Maybe it will in v3.' }.to_json
  end
end

# ===─ Main Application ====================================================================================

$start_time = Time.now.utc
$message_count = 0

def start_service
  EM.run do
    $logger.info "v2 EventMachine reactor started"

    # Start Redis pub/sub before connecting to the exchange
    # so we don't lose ticks during the connection handshake.
    $redis = RedisPubSub.new
    $redis.start

    # Connect to exchange
    $client = EM.connect(
      ENV.fetch('EXCHANGE_HOST', 'localhost'),
      ENV.fetch('EXCHANGE_PORT', '9000').to_i,
      MarketStreamClient,
      ENV.fetch('INSTRUMENTS', 'BTC/USD,ETH/USD').split(','),
      ->(data) {
        $message_count += data.is_a?(Array) ? data.length : 1
      },
      ->(error) {
        $logger.error "Market stream error: #{error.message}"
      }
    )

    # Start REST API in a separate thread
    Thread.new do
      $logger.info "Starting REST API on #{Constants::API_HOST}:#{Constants::API_PORT}"
      MarketStreamAPI.run!
    end

    $logger.info "v2 MarketStream service started successfully"
    $logger.info "  Instruments: #{$client.instrument_ids.join(', ')}"
    $logger.info "  API: http://#{Constants::API_HOST}:#{Constants::API_PORT}"
    $logger.info "  PID: #{Process.pid}"
  end
rescue Interrupt
  $logger.info "Service stopped by interrupt. Cleaning up..."
  $redis&.stop
rescue StandardError => e
  $logger.error "Fatal error starting service: #{e.message}"
  $logger.error e.backtrace.first(10).join("\n")
  $redis&.stop
  exit 1
end

# ===─ CLI =========================================================================================================

case ARGV.first
when 'start'
  $logger.info "v2 MarketStream v#{V2_VERSION} (#{V2_BUILD})"
  start_service
when 'stop'
  $logger.info "Stop requested. Sending SIGTERM to #{Process.pid}"
  Process.kill('TERM', Process.pid)
when 'restart'
  $logger.info "Restarting... This might not work. It usually crashes on restart."
  $logger.info "The v1 service had the same problem. We tried to fix it but ran out of sprint budget."
  exec("ruby", __FILE__, "start")
when 'status'
  puts "MarketStream v#{V2_VERSION}"
  puts "Status: #{$client&.connected ? 'Connected' : 'Disconnected'}"
  puts "Redis: #{$redis&.connected ? 'Connected' : 'Disconnected'}"
  puts "Uptime: #{(Time.now.utc - $start_time).to_i}s"
  puts "Messages: #{$message_count || 0}"
  puts "Fucks given: 0"
when '--version', '-v'
  puts "MarketStream v#{V2_VERSION} (#{V2_BUILD})"
when '--help', '-h'
  puts "Usage: #{$PROGRAM_NAME} [start|stop|restart|status|--version|--help]"
  puts ""
  puts "  start    Start the market stream service"
  puts "  stop     Stop the market stream service"
  puts "  restart  Restart the market stream service (lol)"
  puts "  status   Show service status"
  puts "  --version, -v  Show version"
  puts "  --help, -h     Show this help"
else
  $stderr.puts "Unknown command: #{ARGV.first}"
  $stderr.puts "Usage: #{$PROGRAM_NAME} [start|stop|restart|status]"
  exit 1
end
