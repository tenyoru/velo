//! Linux directory notifications, not recursive. `open` borrows the path only during
//! setup and returns FileNotFound for missing directories: create them or watch an
//! existing parent and retry. Other platforms return UnsupportedOperation.
//! One pending Next per Watch; pin both until ready is consumed, even after cancel.
//! Close only after draining Next. Names borrow Next's caller-owned byte buffer;
//! consume the batch before reusing that buffer. Notifications can coalesce and
//! overflow: rescan/reload on overflow rather than trusting an exact change count.
//! Rename-over saves arrive as moved_in for the destination entry.
//! Removal, unmount or movement of the watched directory ends this watch: the
//! terminal batch contains directory_removed/directory_moved, later Nexts return
//! an empty batch. Reopen explicitly to follow a replacement directory. Linux may
//! defer removal notification until other open handles on the directory close.

const std = @import("std");
const builtin = @import("builtin");
const linux = std.os.linux;
const co = @import("../coroutines/root.zig");
const io = @import("../event/root.zig");
const Watch = @This();

fd: i32,
ended: bool = false,
pending: bool = false,

pub const Mask = struct {
    created: bool = true,
    modified_closed: bool = true,
    moved_in: bool = true,
    moved_out: bool = true,
    deleted: bool = true,
};

pub const Kind = enum {
    created,
    modified_closed,
    moved_in,
    moved_out,
    deleted,
    directory_removed,
    directory_moved,
    overflow,
};

pub const Event = struct {
    kind: Kind,
    name: []const u8,
};

/// A batch may contain fewer events than changes; identical unread events coalesce.
pub const Batch = struct {
    bytes: []const u8,

    pub fn next(self: *Batch) ?Event {
        while (self.bytes.len != 0) {
            const header = std.mem.bytesToValue(Header, self.bytes[0..@sizeOf(Header)]);
            const name = std.mem.sliceTo(self.bytes[@sizeOf(Header)..][0..header.len], 0);
            self.bytes = self.bytes[@sizeOf(Header) + header.len ..];

            const kind = kindOf(header.mask) orelse continue;
            return .{ .kind = kind, .name = name };
        }
        return null;
    }
};

const Header = extern struct { wd: i32, mask: u32, cookie: u32, len: u32 };

/// Each Linux record carries one change, but the watch-end bits must win over the entry bits.
fn kindOf(mask: u32) ?Kind {
    if (mask & linux.IN.Q_OVERFLOW != 0) return .overflow;
    if (mask & linux.IN.MOVE_SELF != 0) return .directory_moved;
    if (mask & (linux.IN.DELETE_SELF | linux.IN.UNMOUNT | linux.IN.IGNORED) != 0) return .directory_removed;
    if (mask & linux.IN.CREATE != 0) return .created;
    if (mask & linux.IN.CLOSE_WRITE != 0) return .modified_closed;
    if (mask & linux.IN.MOVED_TO != 0) return .moved_in;
    if (mask & linux.IN.MOVED_FROM != 0) return .moved_out;
    if (mask & linux.IN.DELETE != 0) return .deleted;
    return null;
}

/// Synchronous setup; does not create directories or retain the path.
pub fn open(path: [:0]const u8, mask: Mask) !Watch {
    if (builtin.os.tag != .linux) return error.UnsupportedOperation;

    const rc = linux.inotify_init1(linux.IN.CLOEXEC | linux.IN.NONBLOCK);
    if (linux.errno(rc) != .SUCCESS) return openError(linux.errno(rc));
    const fd: i32 = @intCast(rc);
    errdefer _ = linux.close(fd);

    var bits: u32 = linux.IN.ONLYDIR | linux.IN.DELETE_SELF | linux.IN.MOVE_SELF;
    if (mask.created) bits |= linux.IN.CREATE;
    if (mask.modified_closed) bits |= linux.IN.CLOSE_WRITE;
    if (mask.moved_in) bits |= linux.IN.MOVED_TO;
    if (mask.moved_out) bits |= linux.IN.MOVED_FROM;
    if (mask.deleted) bits |= linux.IN.DELETE;
    const result = linux.inotify_add_watch(fd, path, bits);
    if (linux.errno(result) != .SUCCESS) return openError(linux.errno(result));

    return .{ .fd = fd };
}

pub fn close(self: *Watch) void {
    std.debug.assert(!self.pending);
    if (builtin.os.tag == .linux) _ = linux.close(self.fd);
    self.* = undefined;
}

/// Single-shot coroutine. Buffer must hold at least 272 bytes (one maximum-name
/// Linux event). Each completed batch drains as many whole records as fit.
pub const Next = struct {
    watch: *Watch,
    buffer: []u8,
    inner: io.Operation.Coroutine(.readable),
    started: bool = false,

    pub fn init(loop: *io.Loop, watch: *Watch, buffer: []u8) Next {
        return .{ .watch = watch, .buffer = buffer, .inner = .init(loop, .{ .fd = if (builtin.os.tag == .linux) watch.fd else undefined }) };
    }

    pub fn poll(self: *Next, task: *co.Task) co.Poll(anyerror!Batch) {
        if (builtin.os.tag != .linux) return .{ .ready = error.UnsupportedOperation };
        if (self.buffer.len < 272) return .{ .ready = error.InvalidArgument };
        if (!self.started) {
            std.debug.assert(!self.watch.pending);
            if (self.watch.ended) return .{ .ready = Batch{ .bytes = &.{} } };
            self.watch.pending = true;
            self.started = true;
        }

        while (true) {
            switch (self.inner.poll(task)) {
                .pending => return .pending,
                .ready => |result| result catch |err| {
                    self.watch.pending = false;
                    return .{ .ready = err };
                },
            }

            const n = while (true) {
                const rc = linux.read(self.watch.fd, self.buffer.ptr, self.buffer.len);
                const e = linux.errno(rc);
                if (e == .INTR) continue;
                if (e == .AGAIN) break @as(?usize, null);
                if (e != .SUCCESS) {
                    self.watch.pending = false;
                    return .{ .ready = openError(e) };
                }
                break @as(?usize, rc);
            };
            if (n) |len| {
                const batch: Batch = .{ .bytes = self.buffer[0..len] };
                var scan = batch;
                while (scan.next()) |ev| {
                    if (ev.kind == .directory_removed or ev.kind == .directory_moved) self.watch.ended = true;
                }
                self.watch.pending = false;
                return .{ .ready = batch };
            }

            self.inner = .init(self.inner.operation.loop, .{ .fd = self.watch.fd });
        }
    }

    pub fn cancel(self: *Next) void {
        self.inner.cancel();
    }

    pub fn deinit(self: *Next) void {
        self.inner.deinit();
    }
};

fn openError(e: linux.E) anyerror {
    return switch (e) {
        .NOENT => error.FileNotFound,
        .NOTDIR => error.NotDir,
        .ACCES, .PERM => error.AccessDenied,
        .NOSPC => error.WatchLimitReached,
        .MFILE, .NFILE => error.FileDescriptorLimitReached,
        .NOMEM => error.SystemResources,
        else => error.Unexpected,
    };
}

test {
    _ = @import("tests/watch.zig");
}
