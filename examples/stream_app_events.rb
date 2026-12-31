# frozen_string_literal: true

# Streams the app events of your account (signals and trades) until you press Ctrl-C. Needs: gem install websocket-driver, and a token
# with the stream:events scope.
# Run: TRADERSPOST_TOKEN=tp_pat_... ruby examples/stream_app_events.rb
require 'set'
require 'traderspost'

client = TradersPost::Client.new(ENV.fetch('TRADERSPOST_TOKEN'))
stream = client.stream(app_events: true)
seen = Set.new

trap('INT') { Thread.new { stream.stop } }

begin
  stream.each do |event|
    case event
    when TradersPost::Stream::Subscribed
      # nothing is replayed: after every connect, read what happened meanwhile from the REST API
      puts 'connected'
    when TradersPost::Stream::AppEvent
      next unless seen.add?(event.event_id)

      puts "#{event.type} #{event.event} #{event.data.dig(event.type, 'id')}"
    when TradersPost::Stream::Notice
      warn "#{event.endpoint}: #{event.message}"
    end
  end
rescue TradersPost::StreamClosedError => e
  abort "the stream was refused (#{e.close_code}): #{e.message}"
end
