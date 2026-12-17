package com.pixwallet.accounts.account;

public final class Cpf {
    private Cpf() {}

    public static String digits(String s) {
        return s == null ? "" : s.replaceAll("\\D", "");
    }

    public static boolean isValid(String raw) {
        String d = digits(raw);
        if (d.length() != 11 || d.chars().distinct().count() == 1) return false;
        return check(d, 9) == d.charAt(9) - '0' && check(d, 10) == d.charAt(10) - '0';
    }

    private static int check(String d, int n) {
        int sum = 0;
        for (int i = 0; i < n; i++) sum += (d.charAt(i) - '0') * (n + 1 - i);
        int r = sum * 10 % 11;
        return r == 10 ? 0 : r;
    }
}
