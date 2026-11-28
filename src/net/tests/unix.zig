const std = @import("std");
const io = @import("../../event/root.zig");
const co = @import("../../coroutines/root.zig");
const Pool = @import("../../workers/root.zig").Pool;
const net = @import("../root.zig");
const support = @import("../../event/tests/support.zig");
const testing = std.testing;

/// A socket file in `testing.tmpDir`, by a path relative to the working directory: Unix socket
/// paths hold about 104 bytes, too few for most absolute temporary paths.
const SocketPath = struct {
    tmp: testing.TmpDir,
    path: []u8,

    fn init() !SocketPath {
        var tmp = testing.tmpDir(.{});
        errdefer tmp.cleanup();
        const path = try std.fmt.allocPrint(testing.allocator, ".zig-cache/tmp/{s}/s", .{tmp.sub_path});

        return .{ .tmp = tmp, .path = path };
    }

    fn deinit(self: SocketPath) void {
        testing.allocator.free(self.path);
        var tmp = self.tmp;
        tmp.cleanup();
    }
};

const Pair = struct {
    server: net.Stream,
    client: net.Stream,

    fn init(loop: *io.Loop, listener: *net.UnixListener, pool: *Pool) !Pair {
        var connected: co.Frame(co.Join(.{ .accept = io.Accept, .dial = net.UnixDial })) = .init(.init(.{
            .accept = listener.accept(.{ .deadline = try io.deadlineIn(io.seconds(5)) }),
            .dial = .init(loop, listener.address, .{ .pool = pool }),
        }));
        const results = loop.block(&connected);
        errdefer if (results.accept) |fd| support.close(fd) else |_| {};
        errdefer if (results.dial) |stream| stream.close() else |_| {};

        var pair: Pair = .{ .server = .init(loop, try results.accept), .client = try results.dial };
        const deadline = try io.deadlineIn(io.seconds(5));
        pair.server.deadline = deadline;
        pair.client.deadline = deadline;

        return pair;
    }

    fn deinit(self: Pair) void {
        self.server.close();
        self.client.close();
    }
};

fn transfer(loop: *io.Loop, sender: net.Stream, receiver: net.Stream, payload: []const u8) !void {
    const buffer = try testing.allocator.alloc(u8, payload.len);
    defer testing.allocator.free(buffer);
    var exchange: co.Frame(co.Join(.{ .send = net.SendAll, .read = net.ReadExact })) = .init(.init(.{
        .send = sender.sendAll(payload),
        .read = receiver.readExact(buffer),
    }));
    const result = loop.block(&exchange);

    try result.send;
    try result.read;
    try testing.expectEqualSlices(u8, payload, buffer);
}

test "unix streams echo small and large payloads both ways and half-close" {
    for (support.modes) |mode| {
        var loop = try support.initLoop(8, mode);
        defer loop.deinit();
        var pool: Pool = undefined;
        try pool.init(testing.allocator, &loop, 1);
        defer pool.deinit();
        const path = try SocketPath.init();
        defer path.deinit();
        var listener: net.UnixListener = try .init(&loop, try .init(path.path), .{});
        defer listener.deinit();
        const pair = try Pair.init(&loop, &listener, &pool);
        defer pair.deinit();
        const payload = try testing.allocator.alloc(u8, 1024 * 1024);
        defer testing.allocator.free(payload);
        for (payload, 0..) |*byte, index| byte.* = @truncate(index * 31);

        try transfer(&loop, pair.client, pair.server, "hello");
        try transfer(&loop, pair.server, pair.client, "hello");
        try transfer(&loop, pair.client, pair.server, payload);
        try transfer(&loop, pair.server, pair.client, payload);
        try pair.client.shutdown(.write);
        var buffer: [1]u8 = undefined;
        var eof: co.Frame(io.Recv) = .init(pair.server.recv(&buffer));

        try testing.expectEqual(0, try loop.block(&eof));
        try transfer(&loop, pair.server, pair.client, "after EOF");
        try support.drained(&loop);
    }
}

test "unix missing path dial fails and releases its descriptor" {
    var loop = try support.initLoop(8, .auto);
    defer loop.deinit();
    var pool: Pool = undefined;
    try pool.init(testing.allocator, &loop, 1);
    defer pool.deinit();
    const path = try SocketPath.init();
    defer path.deinit();
    var dial: co.Frame(net.UnixDial) = .init(.init(&loop, try .init(path.path), .{ .pool = &pool }));

    if (loop.block(&dial)) |stream| {
        stream.close();
        return error.UnexpectedConnection;
    } else |err| try testing.expect(err == error.OsError or err == error.ConnectionRefused);

    try testing.expect(dial.coroutine.fd != null);
    var address: io.SockAddr.un = undefined;
    var len: io.SockLen = @sizeOf(@TypeOf(address));
    try testing.expectError(error.BadFileDescriptor, io.localAddress(dial.coroutine.fd.?, @ptrCast(&address), &len));
    try support.drained(&loop);
}

test "unix address rejects oversized empty and embedded NUL paths before syscalls" {
    const oversized: [net.UnixAddress.max_path_length + 1]u8 = @splat('x');

    try testing.expectError(error.PathTooLong, net.UnixAddress.init(&oversized));
    try testing.expectError(error.InvalidPath, net.UnixAddress.init(""));
    try testing.expectError(error.InvalidPath, net.UnixAddress.init("a\x00b"));
    const boundary = try net.UnixAddress.init(oversized[0..net.UnixAddress.max_path_length]);
    try testing.expectEqual(0, boundary.native.path[net.UnixAddress.max_path_length]);
}

test "unix listener accepts two independent clients and leaves socket file owned by caller" {
    var loop = try support.initLoop(8, .auto);
    defer loop.deinit();
    var pool: Pool = undefined;
    try pool.init(testing.allocator, &loop, 1);
    defer pool.deinit();
    const path = try SocketPath.init();
    defer path.deinit();
    var listener: net.UnixListener = try .init(&loop, try .init(path.path), .{});
    const first = try Pair.init(&loop, &listener, &pool);
    defer first.deinit();
    const second = try Pair.init(&loop, &listener, &pool);
    defer second.deinit();
    listener.deinit();

    try transfer(&loop, first.client, first.server, "first");
    try transfer(&loop, second.client, second.server, "second");
    // Rebinding must fail until the caller removes the original socket file.
    if (net.UnixListener.init(&loop, try .init(path.path), .{})) |replacement| {
        var unexpected = replacement;
        unexpected.deinit();
        return error.UnexpectedRebind;
    } else |_| {}
    try support.drained(&loop);
}

test "unix pending accept cancels drains and deinitializes without leaks" {
    const Cancel = struct {
        accept: *co.Frame(io.Accept),
        timer: io.Timeout,

        pub fn poll(self: *@This(), task: *co.Task) co.Poll(io.Error!void) {
            const result = self.timer.poll(task).value() orelse return .pending;
            result catch |err| return .{ .ready = err };
            if (self.accept.coroutine.operation.state != .inflight) return .{ .ready = error.InvalidArgument };
            self.accept.cancel();
            return .{ .ready = {} };
        }
    };
    for (support.modes) |mode| {
        var loop = try support.initLoop(8, mode);
        defer loop.deinit();
        const path = try SocketPath.init();
        defer path.deinit();
        var listener: net.UnixListener = try .init(&loop, try .init(path.path), .{});
        defer listener.deinit();
        var accept: co.Frame(io.Accept) = .init(listener.accept(.{}));
        defer accept.coroutine.deinit();
        var cancel: co.Frame(Cancel) = .init(.{
            .accept = &accept,
            .timer = .init(&loop, .{ .duration = io.milliseconds(10) }),
        });
        defer cancel.coroutine.timer.deinit();

        loop.executor.spawn(&accept.task);
        loop.executor.spawn(&cancel.task);
        support.run(&loop);

        try cancel.getResult();
        try testing.expectError(error.OperationCanceled, accept.getResult());
        try testing.expectEqual(0, accept.task.outstanding_io);
        try support.drained(&loop);
    }
}

test "unix server cancels its pending accept and drains" {
    const Handler = struct {
        pub fn poll(_: *@This(), _: *co.Task) co.Poll(void) {
            return .{ .ready = {} };
        }

        pub fn cancel(_: *@This()) void {}
    };
    const Session = struct {
        fn connect(_: void, _: net.Stream) Handler {
            return .{};
        }
    };
    const Server = net.UnixServer(Session.connect);
    const Cancel = struct {
        server: *co.Frame(Server),
        timer: io.Timeout,

        pub fn poll(self: *@This(), task: *co.Task) co.Poll(io.Error!void) {
            const result = self.timer.poll(task).value() orelse return .pending;
            result catch |err| return .{ .ready = err };
            self.server.cancel();
            return .{ .ready = {} };
        }
    };
    var loop = try support.initLoop(8, .auto);
    defer loop.deinit();
    const path = try SocketPath.init();
    defer path.deinit();
    var slots: [2]Server.Slot = undefined;
    var server: co.Frame(Server) = .init(try .init(&loop, try .init(path.path), {}, &slots, .{}));
    defer server.coroutine.deinit();
    var cancel: co.Frame(Cancel) = .init(.{
        .server = &server,
        .timer = .init(&loop, .{ .duration = io.milliseconds(10) }),
    });
    defer cancel.coroutine.timer.deinit();

    loop.executor.spawn(&server.task);
    loop.executor.spawn(&cancel.task);
    support.run(&loop);

    try cancel.getResult();
    try server.getResult();
    try testing.expectEqual(0, server.coroutine.stats.accepted);
    try support.drained(&loop);
}
