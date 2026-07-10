package com.fastsync.velocity;

import com.fastsync.preload.PreloadProtocol;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.handler.codec.http.websocketx.BinaryWebSocketFrame;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import io.netty.handler.codec.http.websocketx.PongWebSocketFrame;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.DefaultThreadFactory;
import org.slf4j.Logger;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

/** Authenticated WebSocket endpoint hosted by the Velocity proxy plugin. */
public final class PreloadWebSocketServer implements AutoCloseable {

    public interface Listener {
        void onMessage(String serverName, PreloadProtocol.Message message);
        void onDisconnected(String serverName);
    }

    private static final AttributeKey<String> SERVER_NAME = AttributeKey.valueOf("fastsync.preload.server");
    private static final Pattern SERVER_PATTERN = Pattern.compile("[A-Za-z0-9_.-]{1,64}");

    private final ProxyConfig config;
    private final Logger logger;
    private final Listener listener;
    private final Map<String, Channel> backends = new ConcurrentHashMap<>();
    private EventLoopGroup acceptGroup;
    private EventLoopGroup workerGroup;
    private Channel serverChannel;

    public PreloadWebSocketServer(ProxyConfig config, Logger logger, Listener listener) {
        this.config = config;
        this.logger = logger;
        this.listener = listener;
    }

    public void start() {
        acceptGroup = new NioEventLoopGroup(1,
            new DefaultThreadFactory("FastSync-Preload-Accept", true));
        workerGroup = new NioEventLoopGroup(0,
            new DefaultThreadFactory("FastSync-Preload-IO", true));

        ServerBootstrap bootstrap = new ServerBootstrap()
            .group(acceptGroup, workerGroup)
            .channel(NioServerSocketChannel.class)
            .childOption(ChannelOption.TCP_NODELAY, true)
            .childOption(ChannelOption.SO_KEEPALIVE, true)
            .childHandler(new ChannelInitializer<SocketChannel>() {
                @Override
                protected void initChannel(SocketChannel channel) {
                    channel.pipeline().addLast(new IdleStateHandler(20, 0, 0));
                    channel.pipeline().addLast(new HttpServerCodec());
                    channel.pipeline().addLast(new HttpObjectAggregator(PreloadProtocol.MAX_FRAME_BYTES));
                    channel.pipeline().addLast(new AuthenticationHandler());
                    channel.pipeline().addLast(new WebSocketServerProtocolHandler(
                        config.getPreloadPath(), null, true, PreloadProtocol.MAX_FRAME_BYTES));
                    channel.pipeline().addLast(new FrameHandler());
                }
            });

        ChannelFuture bound = bootstrap.bind(new InetSocketAddress(
            config.getPreloadBindHost(), config.getPreloadPort())).syncUninterruptibly();
        if (!bound.isSuccess()) {
            close();
            throw new IllegalStateException("Failed to bind preload WebSocket", bound.cause());
        }
        serverChannel = bound.channel();
        logger.info("FastSync preload WebSocket listening on {}:{}{}",
            config.getPreloadBindHost(), config.getPreloadPort(), config.getPreloadPath());
    }

    public boolean isConnected(String serverName) {
        Channel channel = backends.get(serverName);
        return channel != null && channel.isActive();
    }

    public CompletableFuture<Void> send(String serverName, PreloadProtocol.Message message) {
        Channel channel = backends.get(serverName);
        if (channel == null || !channel.isActive()) {
            return CompletableFuture.failedFuture(
                new IllegalStateException("backend WebSocket is not connected: " + serverName));
        }
        CompletableFuture<Void> sent = new CompletableFuture<>();
        byte[] encoded = PreloadProtocol.encode(message);
        channel.writeAndFlush(new BinaryWebSocketFrame(Unpooled.wrappedBuffer(encoded)))
            .addListener(future -> {
                if (future.isSuccess()) sent.complete(null);
                else sent.completeExceptionally(future.cause());
            });
        return sent;
    }

    private final class AuthenticationHandler extends SimpleChannelInboundHandler<FullHttpRequest> {
        @Override
        protected void channelRead0(ChannelHandlerContext context, FullHttpRequest request) {
            String path = new QueryStringDecoder(request.uri()).path();
            String authorization = request.headers().get(HttpHeaderNames.AUTHORIZATION);
            String serverName = request.headers().get("X-FastSync-Server");
            String clusterId = request.headers().get("X-FastSync-Cluster");
            boolean valid = request.method().equals(HttpMethod.GET)
                && config.getPreloadPath().equals(path)
                && SERVER_PATTERN.matcher(serverName == null ? "" : serverName).matches()
                && config.getPreloadClusterId().equals(clusterId)
                && secretMatches(authorization);
            if (!valid) {
                reject(context, HttpResponseStatus.UNAUTHORIZED);
                return;
            }
            context.channel().attr(SERVER_NAME).set(serverName);
            context.fireChannelRead(request.retain());
        }

        private boolean secretMatches(String authorization) {
            if (authorization == null || !authorization.startsWith("Bearer ")) return false;
            byte[] supplied = authorization.substring("Bearer ".length()).getBytes(StandardCharsets.UTF_8);
            byte[] expected = config.getPreloadSharedSecret().getBytes(StandardCharsets.UTF_8);
            return MessageDigest.isEqual(supplied, expected);
        }

        private void reject(ChannelHandlerContext context, HttpResponseStatus status) {
            ByteBuf content = Unpooled.copiedBuffer(status.toString(), StandardCharsets.US_ASCII);
            FullHttpResponse response = new DefaultFullHttpResponse(
                HttpVersion.HTTP_1_1, status, content);
            HttpUtil.setContentLength(response, content.readableBytes());
            context.writeAndFlush(response).addListener(future -> context.close());
        }
    }

    private final class FrameHandler extends SimpleChannelInboundHandler<WebSocketFrame> {
        private String registeredName;

        @Override
        public void userEventTriggered(ChannelHandlerContext context, Object event) throws Exception {
            if (event instanceof WebSocketServerProtocolHandler.HandshakeComplete) {
                registeredName = context.channel().attr(SERVER_NAME).get();
                Channel previous = backends.put(registeredName, context.channel());
                if (previous != null && previous != context.channel()) {
                    previous.writeAndFlush(new CloseWebSocketFrame(1008, "replaced by a new backend connection"))
                        .addListener(future -> previous.close());
                }
                logger.info("FastSync preload backend connected: {}", registeredName);
            } else if (event instanceof IdleStateEvent) {
                context.writeAndFlush(new CloseWebSocketFrame(1001, "backend heartbeat timeout"))
                    .addListener(future -> context.close());
                return;
            }
            super.userEventTriggered(context, event);
        }

        @Override
        protected void channelRead0(ChannelHandlerContext context, WebSocketFrame frame) {
            if (frame instanceof BinaryWebSocketFrame binary) {
                int length = binary.content().readableBytes();
                if (length <= 0 || length > PreloadProtocol.MAX_FRAME_BYTES) {
                    protocolClose(context, "invalid frame length");
                    return;
                }
                byte[] bytes = new byte[length];
                binary.content().readBytes(bytes);
                try {
                    PreloadProtocol.Message message = PreloadProtocol.decode(bytes);
                    if (!message.isResult()) {
                        protocolClose(context, "backend sent a command frame");
                        return;
                    }
                    listener.onMessage(registeredName, message);
                } catch (IllegalArgumentException malformed) {
                    logger.warn("Rejected malformed preload frame from {}", registeredName, malformed);
                    protocolClose(context, "malformed frame");
                }
            } else if (frame instanceof PingWebSocketFrame ping) {
                context.writeAndFlush(new PongWebSocketFrame(ping.content().retain()));
            } else if (frame instanceof PongWebSocketFrame) {
                // Keepalive acknowledgement.
            } else if (frame instanceof CloseWebSocketFrame close) {
                context.writeAndFlush(close.retain()).addListener(future -> context.close());
            } else if (frame instanceof TextWebSocketFrame) {
                protocolClose(context, "text frames are not supported");
            }
        }

        private void protocolClose(ChannelHandlerContext context, String reason) {
            context.writeAndFlush(new CloseWebSocketFrame(1002, reason))
                .addListener(future -> context.close());
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) throws Exception {
            if (registeredName != null && backends.remove(registeredName, context.channel())) {
                logger.warn("FastSync preload backend disconnected: {}", registeredName);
                listener.onDisconnected(registeredName);
            }
            super.channelInactive(context);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            logger.warn("FastSync preload WebSocket error from {}", registeredName, cause);
            context.close();
        }
    }

    @Override
    public void close() {
        backends.values().forEach(channel ->
            channel.writeAndFlush(new CloseWebSocketFrame(1001, "proxy shutdown"))
                .addListener(future -> channel.close()));
        backends.clear();
        if (serverChannel != null) {
            serverChannel.close().awaitUninterruptibly(2, TimeUnit.SECONDS);
            serverChannel = null;
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitUninterruptibly();
            workerGroup = null;
        }
        if (acceptGroup != null) {
            acceptGroup.shutdownGracefully(0, 2, TimeUnit.SECONDS).awaitUninterruptibly();
            acceptGroup = null;
        }
    }
}
