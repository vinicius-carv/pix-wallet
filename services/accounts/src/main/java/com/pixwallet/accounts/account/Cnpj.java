package com.pixwallet.accounts.account;

public final class Cnpj {
    private static final int[] W1 = {5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2};
    private static final int[] W2 = {6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2};

    private Cnpj() {}

    public static String digits(String s) {
        return s == null ? "" : s.replaceAll("\\D", "");
    }

    public static boolean isValid(String raw) {
        String d = digits(raw);
        if (d.length() != 14 || d.chars().distinct().count() == 1) return false;
        return check(d, W1) == d.charAt(12) - '0' && check(d, W2) == d.charAt(13) - '0';
    }

    private static int check(String d, int[] w) {
        int sum = 0;
        for (int i = 0; i < w.length; i++) sum += (d.charAt(i) - '0') * w[i];
        int r = sum % 11;
        return r < 2 ? 0 : 11 - r;
    }
}
