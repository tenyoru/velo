const std = @import("std");
const linux = std.os.linux;
const io = @import("../root.zig");
const states = @import("../../state.zig");
const assert = std.debug.assert;
const Epoll = @import("Epoll.zig");

pub const Loop = @import("Linux.zig");

pub const OperationState = union {
    uring: struct {
        cancel: states.Cancel = .none,
        message: linux.msghdr = undefined,
        vector: std.posix.iovec = undefined,
    },
    epoll: Epoll.OperationState,
    timer: Epoll.Deadlines.Node,

    // A constant default lets constructors write in place; `prepare` claims the io_uring arm.
    pub const init: OperationState = .{ .epoll = .{} };
};

pub const NativeError = linux.E;

pub fn now() io.Error!io.Timespec {
    var time: linux.timespec = undefined;
    if (linux.errno(linux.clock_gettime(.MONOTONIC, &time)) != .SUCCESS) return error.OsError;

    return .{ .sec = time.sec, .nsec = time.nsec };
}

pub fn errno(raw: ?i32) ?NativeError {
    const value = raw orelse return null;
    return if (value < 0) @fromBackingInt(@intCast(-value)) else null;
}

pub fn mapError(e: linux.E) io.Error {
    return switch (e) {
        .TIMEDOUT => error.Timeout,
        .CANCELED => error.OperationCanceled,
        .CONNREFUSED => error.ConnectionRefused,
        .CONNRESET => error.ConnectionResetByPeer,
        .PIPE => error.BrokenPipe,
        .AGAIN => error.WouldBlock,
        .BADF => error.BadFileDescriptor,
        .INVAL => error.InvalidArgument,
        .NOMEM, .NOBUFS => error.SystemResources,
        .MSGSIZE => error.MessageTooBig,
        else => error.OsError,
    };
}

pub fn tcpSocket(family: io.AddressFamily) io.Error!io.Socket {
    const rc = linux.socket(
        if (family == .ipv4) linux.AF.INET else linux.AF.INET6,
        linux.SOCK.STREAM | linux.SOCK.CLOEXEC,
        0,
    );
    const e = linux.errno(rc);
    if (e != .SUCCESS) return mapError(e);

    return @intCast(rc);
}

pub fn unixSocket() io.Error!io.Socket {
    const rc = linux.socket(linux.AF.UNIX, linux.SOCK.STREAM | linux.SOCK.CLOEXEC, 0);
    const e = linux.errno(rc);
    if (e != .SUCCESS) return mapError(e);

    return @intCast(rc);
}

pub fn udpSocket(family: io.AddressFamily) io.Error!io.Socket {
    const rc = linux.socket(
        if (family == .ipv4) linux.AF.INET else linux.AF.INET6,
        linux.SOCK.DGRAM | linux.SOCK.CLOEXEC,
        0,
    );
    const e = linux.errno(rc);
    if (e != .SUCCESS) return mapError(e);

    return @intCast(rc);
}

pub fn shutdownSocket(fd: io.Socket, how: io.ShutdownHow) io.Error!void {
    const e = linux.errno(linux.shutdown(fd, switch (how) {
        .read => 0,
        .write => 1,
        .both => 2,
    }));
    if (e != .SUCCESS) return mapError(e);
}

pub fn datagram(op: *const io.Operation, message: *linux.msghdr, vector: *std.posix.iovec) *linux.msghdr {
    message.* = .{
        .name = null,
        .namelen = 0,
        .iov = @ptrCast(vector),
        .iovlen = 1,
        .control = null,
        .controllen = 0,
        .flags = 0,
    };

    switch (op.data) {
        .sendto => |v| {
            vector.* = .{ .base = @constCast(v.buffer.ptr), .len = v.buffer.len };
            message.name = @constCast(v.address);
            message.namelen = v.address_len;
        },
        .recvfrom => |v| {
            vector.* = .{ .base = v.buffer.ptr, .len = v.buffer.len };
            message.name = v.address;
            message.namelen = v.address_len.*;
        },
        else => unreachable,
    }

    return message;
}

/// Fills datagrams already queued on `fd`, without waiting, up to `io.max_batch`; returns
/// the count or a negated errno like the syscall. Epoll receives whole batches this way.
pub fn receiveBatch(fd: linux.fd_t, datagrams: []io.Datagram) usize {
    const count = @min(datagrams.len, io.max_batch);
    if (count == 0) return 0;

    var headers: [io.max_batch]linux.mmsghdr = undefined;
    var vectors: [io.max_batch]std.posix.iovec = undefined;
    for (headers[0..count], vectors[0..count], datagrams[0..count]) |*header, *vector, *slot|
        header.* = .{ .hdr = batchMessage(slot, vector), .len = 0 };

    const rc = linux.recvmmsg(fd, &headers, @intCast(count), linux.MSG.DONTWAIT, null);
    if (linux.errno(rc) != .SUCCESS) return rc;
    for (headers[0..rc], datagrams[0..rc]) |header, *slot| record(slot, header.hdr, header.len);
    return rc;
}

fn batchMessage(slot: *io.Datagram, vector: *std.posix.iovec) linux.msghdr {
    vector.* = .{ .base = slot.buffer.ptr, .len = slot.buffer.len };
    return .{
        .name = &slot.address.any,
        .namelen = @sizeOf(io.AddressStorage),
        .iov = @ptrCast(vector),
        .iovlen = 1,
        .control = null,
        .controllen = 0,
        .flags = 0,
    };
}

fn record(slot: *io.Datagram, message: linux.msghdr, len: usize) void {
    slot.len = len;
    slot.truncated = message.flags & linux.MSG.TRUNC != 0;
    slot.address_len = message.namelen;
}

/// io_uring waited for the first datagram; the rest of the batch is what is already queued.
/// Preserve received datagrams if draining stops on an error.
fn drain(op: *io.Operation, first: i32) i32 {
    const v = op.data.recvbatch;
    record(&v.datagrams[0], op.native.uring.message, @intCast(first));
    const more = receiveBatch(v.fd, v.datagrams[1..@min(v.datagrams.len, io.max_batch)]);
    return 1 + if (linux.errno(more) == .SUCCESS) @as(i32, @intCast(more)) else 0;
}

pub fn bind(fd: io.Socket, address: *const io.SockAddr, len: io.SockLen) io.Error!void {
    const e = linux.errno(linux.bind(fd, address, len));
    if (e != .SUCCESS) return mapError(e);
}

pub fn listen(fd: io.Socket, backlog: u31) io.Error!void {
    const e = linux.errno(linux.listen(fd, backlog));
    if (e != .SUCCESS) return mapError(e);
}

pub fn localAddress(fd: io.Socket, address: *io.SockAddr, len: *io.SockLen) io.Error!void {
    const e = linux.errno(linux.getsockname(fd, address, len));
    if (e != .SUCCESS) return mapError(e);
}

pub fn closeSocket(fd: io.Socket) io.Error!void {
    const e = linux.errno(linux.close(fd));
    if (e != .SUCCESS) return mapError(e);
}

pub fn prepare(op: *io.Operation, sqe: *linux.io_uring_sqe, timer: ?*linux.io_uring_sqe) void {
    // Datagram fields are written before use; initializing only `cancel` avoids an 80-byte memset.
    op.native = .{ .uring = undefined };
    const native = &op.native.uring;
    native.cancel = .none;
    switch (op.data) {
        .connect => |v| sqe.prep_connect(v.fd, v.address, v.address_len),
        .accept => |v| sqe.prep_accept(v.fd, null, null, linux.SOCK.CLOEXEC),
        .send => |v| sqe.prep_send(
            v.fd,
            v.buffer[0..@min(v.buffer.len, std.math.maxInt(i32))],
            linux.MSG.NOSIGNAL,
        ),
        .recv => |v| sqe.prep_recv(v.fd, v.buffer[0..@min(v.buffer.len, std.math.maxInt(i32))], 0),
        .sendto => |v| sqe.prep_sendmsg(v.fd, @ptrCast(datagram(op, &native.message, &native.vector)), linux.MSG.NOSIGNAL),
        .recvfrom => |v| sqe.prep_recvmsg(v.fd, datagram(op, &native.message, &native.vector), 0),
        .recvbatch => |v| {
            native.message = batchMessage(&v.datagrams[0], &native.vector);
            sqe.prep_recvmsg(v.fd, &native.message, 0);
        },
        .readable => |v| sqe.prep_poll_add(v.fd, linux.POLL.IN),
        .close => |v| sqe.prep_close(v.fd),
        .timeout => unreachable,
        .read_at => |v| sqe.prep_read(v.file.handle, v.buffer[0..@min(v.buffer.len, std.math.maxInt(i32))], v.offset),
        .write_at => |v| sqe.prep_write(v.file.handle, v.buffer[0..@min(v.buffer.len, std.math.maxInt(i32))], v.offset),
        .sync => |v| sqe.prep_fsync(v.file.handle, if (v.data_only) linux.IORING_FSYNC_DATASYNC else 0),
    }

    // Match the submitted, clamped range rather than the caller's full slice.
    if (sqe.opcode == .READ or sqe.opcode == .WRITE) {
        for (op.loop.buffers, 0..) |buffer, index| {
            const base = @intFromPtr(buffer.ptr);
            if (sqe.addr < base) continue;
            const offset = sqe.addr - base;
            if (offset > buffer.len or sqe.len > buffer.len - offset) continue;

            sqe.opcode = if (sqe.opcode == .READ) .READ_FIXED else .WRITE_FIXED;
            sqe.buf_index = @intCast(index);
            break;
        }
    }

    const id: u64 = @intFromPtr(op);
    assert(id & 3 == 0);
    sqe.user_data = id;

    if (timer) |t| {
        sqe.flags |= linux.IOSQE_IO_LINK;
        t.prep_link_timeout(&op.time, linux.IORING_TIMEOUT_ABS);
        t.user_data = id | 1;
    }

    op.state = .inflight;
}

pub fn complete(op: *io.Operation, is_timer: bool, res: i32) void {
    assert(op.state == .inflight);

    if (is_timer) {
        assert(op.linked and op.timer == null);
        op.timer = res;
    } else {
        assert(op.primary == null);
        op.primary = res;
        if (op.data == .recvfrom and res >= 0)
            op.data.recvfrom.address_len.* = op.native.uring.message.namelen;
        if (op.data == .recvbatch and res >= 0) op.primary = drain(op, res);
    }

    finishIfReady(op);
}

pub fn cancelComplete(op: *io.Operation) void {
    assert(op.state == .inflight and op.native.uring.cancel == .submitted);

    op.native.uring.cancel = .done;
    finishIfReady(op);
}

fn finishIfReady(op: *io.Operation) void {
    if (op.primary == null or (op.linked and op.timer == null)) return;

    // A cancellation CQE also carries this operation's address.
    if (op.native.uring.cancel == .pending or op.native.uring.cancel == .submitted) return;

    op.finish(result(op));
}

fn result(op: *const io.Operation) io.Error!usize {
    const p = op.primary.?;
    if (p >= 0) {
        if (op.data == .recvfrom and op.native.uring.message.flags & linux.MSG.TRUNC != 0)
            return error.MessageTooBig;

        return @intCast(p);
    }

    const e = errno(p).?;
    if (op.linked) {
        const t = errno(op.timer);
        if (e == .CANCELED and t == .TIME) return error.Timeout;
        if (t) |te| {
            if (te != .TIME and te != .CANCELED and te != .ALREADY) return mapError(te);
        } else return error.OsError;
    }

    return mapError(e);
}
