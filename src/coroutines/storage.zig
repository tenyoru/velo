//! Raw child storage for state machines whose active child is named by a separate tag.

const std = @import("std");

/// Pinned, externally tagged children: never read/copy storage while a child is pending.
/// Raw bytes avoid union safety checks that can copy concurrently published worker results.
/// Initialize the selected field before use and drain it before reusing the storage.
pub fn Storage(comptime U: type) type {
    const size = comptime blk: {
        var largest: usize = 0;
        for (@typeInfo(U).@"union".field_types) |T| largest = @max(largest, @sizeOf(T));
        break :blk largest;
    };

    return struct {
        bytes: [size]u8 align(@alignOf(U)) = undefined,

        const Self = @This();

        pub fn init(comptime name: []const u8, value: @FieldType(U, name)) Self {
            var self: Self = .{};
            self.get(name).* = value;
            return self;
        }

        pub fn get(self: *Self, comptime name: []const u8) *@FieldType(U, name) {
            return @ptrCast(&self.bytes);
        }
    };
}

test "child storage preserves alignment and initialized values" {
    const U = union { small: u8, large: u128 };
    const S = Storage(U);
    try std.testing.expect(@sizeOf(S) <= @sizeOf(U));
    try std.testing.expect(@alignOf(S) >= @alignOf(u128));

    var storage = S.init("small", 7);
    try std.testing.expectEqual(7, storage.get("small").*);
    storage.get("large").* = std.math.maxInt(u128);
    try std.testing.expectEqual(std.math.maxInt(u128), storage.get("large").*);
}
