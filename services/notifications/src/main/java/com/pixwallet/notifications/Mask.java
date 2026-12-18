package com.pixwallet.notifications;

public final class Mask {
    private Mask() {}

    /** For logs only: keeps the last 4 characters. */
    public static String tail(Object id) {
        String s = String.valueOf(id);
        return s.length() <= 4 ? "****" : "****" + s.substring(s.length() - 4);
    }
}
