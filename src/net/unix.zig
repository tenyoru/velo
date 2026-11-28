//! Pathname Unix stream sockets. The caller owns directory permissions and socket-file
//! removal: listen never unlinks or chmods. On Windows, use the directory's ACL, not a mode.

const std = @import("std");
const builtin = @import("builtin");
const io = @import("../event/root.zig");
const co = @import("../coroutines/root.zig");
const Pool = @import("../workers/root.zig").Pool;
const net = @import("root.zig");

pub const UnixAddress = struct {
    native: io.SockAddr.un,

    pub const max_path_length = @sizeOf(@FieldType(io.SockAddr.un, "path")) - 1;

    /// Pathnames only; embedded NULs and empty paths are rejected before any syscall.
    pub fn init(path: []const u8) error{ PathTooLong, InvalidPath }!UnixAddress {
        if (path.len > max_path_length) return error.PathTooLong;
        if (path.len == 0 or std.mem.indexOfScalar(u8, path, 0) != null) return error.InvalidPath;

        var address: UnixAddress = .{ .native = .{ .path = @splat(0) } };
        @memcpy(address.native.path[0..path.len], path);

        return address;
    }

    pub fn ptr(self: *const UnixAddress) *const io.SockAddr {
        return @ptrCast(&self.native);
    }

    pub fn len(_: *const UnixAddress) io.SockLen {
        return @sizeOf(io.SockAddr.un);
    }
};

pub const UnixListener = struct {
    loop: *io.Loop,
    fd: io.Socket,
    address: UnixAddress,

    pub const Options = net.Listener.Options;

    /// Leaves an existing socket file intact; the caller must remove it before rebinding.
    pub fn init(loop: *io.Loop, address: UnixAddress, options: Options) io.Error!UnixListener {
        const fd = try io.unixSocket();
        errdefer closeSocket(fd);

        try io.bind(fd, address.ptr(), address.len());
        try io.listen(fd, options.backlog);

        return .{ .loop = loop, .fd = fd, .address = address };
    }

    /// Consume every accept first. The socket file remains the caller's responsibility.
    pub fn deinit(self: *UnixListener) void {
        closeSocket(self.fd);
    }

    pub fn accept(self: *const UnixListener, options: struct { deadline: ?io.Timespec = null }) io.Accept {
        return .init(self.loop, .{ .fd = self.fd, .deadline = options.deadline });
    }
};

/// Owns its socket until success; failures close it. Pin until ready is consumed.
/// Windows requires a pool on this loop; claimed worker connects finish even after cancel.
/// Windows deadlines are unsupported (InvalidArgument), since blocking connect cannot time out.
pub const UnixDial = struct {
    loop: *io.Loop,
    address: UnixAddress,
    options: Options,
    fd: ?io.Socket = null,
    connect: Connect = undefined,
    canceled: bool = false,

    const Connect = if (builtin.os.tag == .windows) Pool.Work(io.backend.UnixConnect) else io.Connect;
    pub const Options = struct {
        deadline: ?io.Timespec = null,
        pool: ?*Pool = null,
    };

    pub fn init(loop: *io.Loop, address: UnixAddress, options: Options) UnixDial {
        return .{ .loop = loop, .address = address, .options = options };
    }

    pub fn poll(self: *UnixDial, task: *co.Task) co.Poll(io.Error!net.Stream) {
        if (self.fd == null) {
            if (self.canceled or task.cancel_requested or self.loop.control.isShuttingDown())
                return .{ .ready = error.OperationCanceled };

            if (builtin.os.tag == .windows) {
                if (self.options.deadline != null or self.options.pool == null or
                    self.options.pool.?.loop != self.loop) return .{ .ready = error.InvalidArgument };
            }
            self.fd = io.unixSocket() catch |err| return .{ .ready = err };
            if (builtin.os.tag == .windows) {
                self.connect = .init(self.options.pool.?, .{
                    .fd = self.fd.?,
                    .address = self.address.ptr(),
                    .address_len = self.address.len(),
                });
            } else {
                self.connect = .init(self.loop, .{
                    .fd = self.fd.?,
                    .address = self.address.ptr(),
                    .address_len = self.address.len(),
                    .deadline = self.options.deadline,
                });
            }
        }

        const result = self.connect.poll(task).value() orelse return .pending;
        result catch |err| {
            closeSocket(self.fd.?);
            return .{ .ready = @errorCast(err) };
        };

        return .{ .ready = net.Stream.init(self.loop, self.fd.?) };
    }

    pub fn cancel(self: *UnixDial) void {
        self.canceled = true;
        if (self.fd != null) self.connect.cancel();
    }
};

fn closeSocket(fd: io.Socket) void {
    io.closeSocket(fd) catch |err| switch (err) {
        error.BadFileDescriptor => unreachable,
        else => {},
    };
}
