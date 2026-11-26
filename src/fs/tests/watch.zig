const std = @import("std");
const builtin = @import("builtin");
const Watch = @import("../Watch.zig");
const io = @import("../../event/root.zig");
const co = @import("../../coroutines/root.zig");
const support = @import("../../event/tests/support.zig");
const testing = std.testing;

const Fixture = struct {
    dir: std.Io.Dir,
    path: [:0]u8,
    closed: bool = false,

    fn init() !Fixture {
        const cwd = std.Io.Dir.cwd();
        try cwd.createDirPath(testing.io, ".scratch/watch");
        var random: [8]u8 = undefined;
        testing.io.random(&random);
        const path = try std.fmt.allocPrintSentinel(testing.allocator, ".scratch/watch/{x}", .{std.mem.readInt(u64, &random, .little)}, 0);
        errdefer testing.allocator.free(path);
        try cwd.createDir(testing.io, path, .default_dir);
        const dir = try cwd.openDir(testing.io, path, .{});
        return .{ .dir = dir, .path = path };
    }

    fn deinit(self: *Fixture) void {
        if (!self.closed) self.dir.close(testing.io);
        std.Io.Dir.cwd().deleteTree(testing.io, self.path) catch {};
        testing.allocator.free(self.path);
    }

    fn write(self: *Fixture, name: []const u8) !void {
        try self.dir.writeFile(testing.io, .{ .sub_path = name, .data = "new config" });
    }
};

fn loopFor(mode: io.Loop.Backend) !io.Loop {
    return io.Loop.initWithBackend(.{ .entries = 8 }, mode);
}

fn batch(loop: *io.Loop, watch: *Watch, buffer: []u8) !Watch.Batch {
    var frame: co.Frame(io.WithTimeout(Watch.Next)) = .{
        .coroutine = .init(loop, .init(loop, watch, buffer), .{ .duration = .{ .sec = 2, .nsec = 0 } }),
    };
    loop.executor.spawn(&frame.task);
    support.run(loop);
    defer frame.coroutine.child.deinit();
    return frame.getResult();
}

fn contains(events: Watch.Batch, kind: Watch.Kind, name: []const u8) bool {
    var scan = events;
    while (scan.next()) |ev| {
        if (ev.kind == kind and std.mem.eql(u8, ev.name, name)) return true;
    }
    return false;
}

test "watch write in place and close" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_]io.Loop.Backend{ .uring, .epoll }) |mode| {
        var loop = try loopFor(mode);
        defer loop.deinit();
        var fixture = try Fixture.init();
        defer fixture.deinit();
        try fixture.write("config.toml");
        var watch = try Watch.open(fixture.path, .{});
        defer watch.close();

        const Writer = struct {
            fixture: *Fixture,
            timer: io.Timeout,

            pub fn poll(self: *@This(), task: *co.Task) co.Poll(anyerror!void) {
                switch (self.timer.poll(task)) {
                    .pending => return .pending,
                    .ready => |result| result catch |err| return .{ .ready = err },
                }
                return .{ .ready = self.fixture.write("config.toml") };
            }
        };
        var writer: co.Frame(Writer) = .{ .coroutine = .{
            .fixture = &fixture,
            .timer = .init(&loop, .{ .duration = .{ .sec = 0, .nsec = 5_000_000 } }),
        } };

        loop.executor.spawn(&writer.task);
        var buffer: [4096]u8 = undefined;
        const events = try batch(&loop, &watch, &buffer);

        try writer.getResult();
        writer.coroutine.timer.deinit();
        try testing.expect(contains(events, .modified_closed, "config.toml"));
        try support.drained(&loop);
    }
}

test "watch atomic rename over target and moved out" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_]io.Loop.Backend{ .uring, .epoll }) |mode| {
        var loop = try loopFor(mode);
        defer loop.deinit();
        var fixture = try Fixture.init();
        defer fixture.deinit();
        try fixture.write("config.toml");
        var watch = try Watch.open(fixture.path, .{});
        defer watch.close();

        try fixture.write("config.tmp");
        try fixture.dir.rename("config.tmp", fixture.dir, "config.toml", testing.io);
        var buffer: [4096]u8 = undefined;
        const events = try batch(&loop, &watch, &buffer);

        try testing.expect(contains(events, .moved_in, "config.toml"));
        try testing.expect(contains(events, .moved_out, "config.tmp"));
        try support.drained(&loop);
    }
}

test "watch delete entry" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_]io.Loop.Backend{ .uring, .epoll }) |mode| {
        var loop = try loopFor(mode);
        defer loop.deinit();
        var fixture = try Fixture.init();
        defer fixture.deinit();
        try fixture.write("config.toml");
        var watch = try Watch.open(fixture.path, .{});
        defer watch.close();

        try fixture.dir.deleteFile(testing.io, "config.toml");
        var buffer: [4096]u8 = undefined;
        const events = try batch(&loop, &watch, &buffer);

        try testing.expect(contains(events, .deleted, "config.toml"));
        try support.drained(&loop);
    }
}

test "watch create new entry with mask" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_]io.Loop.Backend{ .uring, .epoll }) |mode| {
        var loop = try loopFor(mode);
        defer loop.deinit();
        var fixture = try Fixture.init();
        defer fixture.deinit();
        var watch = try Watch.open(fixture.path, .{ .modified_closed = false });
        defer watch.close();

        try fixture.write("new.toml");
        var buffer: [4096]u8 = undefined;
        const events = try batch(&loop, &watch, &buffer);

        try testing.expect(contains(events, .created, "new.toml"));
        try testing.expect(!contains(events, .modified_closed, "new.toml"));
        try support.drained(&loop);
    }
}

test "watch directory removal ends wait" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_]io.Loop.Backend{ .uring, .epoll }) |mode| {
        var loop = try loopFor(mode);
        defer loop.deinit();
        var fixture = try Fixture.init();
        defer fixture.deinit();
        var watch = try Watch.open(fixture.path, .{});
        defer watch.close();

        fixture.dir.close(testing.io);
        fixture.closed = true;
        try std.Io.Dir.cwd().deleteDir(testing.io, fixture.path);
        var buffer: [4096]u8 = undefined;
        const events = try batch(&loop, &watch, &buffer);

        try testing.expect(contains(events, .directory_removed, ""));
        try testing.expectEqual(0, (try batch(&loop, &watch, &buffer)).bytes.len);
        try support.drained(&loop);
    }
}

test "watch many queued changes retain final event across batches" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_]io.Loop.Backend{ .uring, .epoll }) |mode| {
        var loop = try loopFor(mode);
        defer loop.deinit();
        var fixture = try Fixture.init();
        defer fixture.deinit();
        var watch = try Watch.open(fixture.path, .{});
        defer watch.close();

        for (0..100) |i| {
            var name: [32]u8 = undefined;
            try fixture.write(try std.fmt.bufPrint(&name, "entry-{d}", .{i}));
        }
        for (0..100) |_| try fixture.write("same.toml");
        try fixture.write("final.toml");
        var buffer: [272]u8 = undefined;
        var found = false;
        var batches: usize = 0;
        while (!found and batches < 200) : (batches += 1) {
            const events = try batch(&loop, &watch, &buffer);
            found = contains(events, .modified_closed, "final.toml");
        }

        try testing.expect(found);
        try testing.expect(batches > 1);
        try support.drained(&loop);
    }
}

test "watch cancel pending wait and reuse watch" {
    if (builtin.os.tag != .linux) return error.SkipZigTest;
    for ([_]io.Loop.Backend{ .uring, .epoll }) |mode| {
        var loop = try loopFor(mode);
        defer loop.deinit();
        var fixture = try Fixture.init();
        defer fixture.deinit();
        var watch = try Watch.open(fixture.path, .{});
        defer watch.close();
        var buffer: [4096]u8 = undefined;
        var frame: co.Frame(Watch.Next) = .{ .coroutine = .init(&loop, &watch, &buffer) };
        loop.executor.spawn(&frame.task);
        const Canceller = struct {
            target: *co.Frame(Watch.Next),
            timer: io.Timeout,
            inflight: bool = false,

            pub fn poll(self: *@This(), task: *co.Task) co.Poll(anyerror!void) {
                switch (self.timer.poll(task)) {
                    .pending => return .pending,
                    .ready => |result| result catch |err| return .{ .ready = err },
                }
                self.inflight = self.target.coroutine.inner.operation.state == .inflight;
                self.target.cancel();
                self.target.cancel();
                return .{ .ready = {} };
            }
        };
        var canceller: co.Frame(Canceller) = .{ .coroutine = .{
            .target = &frame,
            .timer = .init(&loop, .{ .duration = .{ .sec = 0, .nsec = 5_000_000 } }),
        } };

        loop.executor.spawn(&canceller.task);
        support.run(&loop);
        try canceller.getResult();
        canceller.coroutine.timer.deinit();
        try testing.expect(canceller.coroutine.inflight);

        try testing.expectError(error.OperationCanceled, frame.getResult());
        frame.coroutine.deinit();
        try fixture.write("after.toml");
        try testing.expect(contains(try batch(&loop, &watch, &buffer), .created, "after.toml"));
        try support.drained(&loop);
    }
}

test "watch missing path and unsupported platforms" {
    if (builtin.os.tag != .linux) {
        try testing.expectError(error.UnsupportedOperation, Watch.open(".", .{}));
        return;
    }
    var fixture = try Fixture.init();
    defer fixture.deinit();
    const missing = try std.fmt.allocPrintSentinel(testing.allocator, "{s}/absent", .{fixture.path}, 0);
    defer testing.allocator.free(missing);

    try testing.expectError(error.FileNotFound, Watch.open(missing, .{}));
}

test "watch overflow batch decoding" {
    const header = [_]u32{ @bitCast(@as(i32, -1)), std.os.linux.IN.Q_OVERFLOW, 0, 0 };
    var events: Watch.Batch = .{ .bytes = std.mem.asBytes(&header) };

    try testing.expectEqual(Watch.Kind.overflow, events.next().?.kind);
    try testing.expectEqual(null, events.next());
}
