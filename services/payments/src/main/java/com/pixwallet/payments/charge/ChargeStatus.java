package com.pixwallet.payments.charge;

/** PENDING → PAYING → PAID | EXPIRED (from PENDING), PAYING → PENDING when the payment fails. */
public enum ChargeStatus { PENDING, PAYING, PAID, EXPIRED }
