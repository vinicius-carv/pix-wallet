package com.pixwallet.accounts;

public final class Mask {
    private Mask() {}

    /** Hides everything but the last 2 characters; for logs only. */
    public static String tail(String s) {
        if (s == null || s.length() <= 2) return "**";
        return "*".repeat(s.length() - 2) + s.substring(s.length() - 2);
    }
}
