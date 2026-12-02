package main

import (
	"testing"
)

func policyRequest(sender, recipient string) string {
	return "sasl_username=alice\nclient_address=10.0.0.1\nsender=" + sender + "\nrecipient=" + recipient + "\n\n"
}

func TestBlacklistedSenderIsRejected(t *testing.T) {
	store, db := newFakeDB(t)
	withPolicyCfg(t, "10")
	store.blockSender("%@spam.example")

	// handleRequest lowercases the line, so an uppercase address is stored in
	// lowercase; the SQL lower() comparison must still match.
	resp := exchangeWithDB(t, db, policyRequest("User@Spam.Example", "friend@example.com"))
	if want := "action=REJECT text=bad sender\n\n"; resp != want {
		t.Fatalf("response = %q, want %q", resp, want)
	}
	if _, _, ok := store.quota("U", "alice"); ok {
		t.Error("a blacklisted sender must not get a quota row")
	}
}

func TestBlacklistedRecipientIsRejected(t *testing.T) {
	store, db := newFakeDB(t)
	withPolicyCfg(t, "10")
	store.blockRecipient("%@blocked.example")

	resp := exchangeWithDB(t, db, policyRequest("friend@example.com", "Bob@Blocked.Example"))
	if want := "action=REJECT text=bad recipient\n\n"; resp != want {
		t.Fatalf("response = %q, want %q", resp, want)
	}
	if _, _, ok := store.quota("U", "alice"); ok {
		t.Error("a blacklisted recipient must not get a quota row")
	}
}

func TestBlacklistExactPatternDoesNotMatchSubstring(t *testing.T) {
	store, db := newFakeDB(t)
	withPolicyCfg(t, "10")
	store.blockSender("bad@example.com")

	// "notbad@example.com" must not match the exact pattern.
	if resp := exchangeWithDB(t, db, policyRequest("notbad@example.com", "friend@example.com")); resp != "action=DUNNO\n\n" {
		t.Fatalf("response = %q, want action=DUNNO", resp)
	}
	if _, _, ok := store.quota("U", "alice"); !ok {
		t.Error("an allowed sender should get a quota row")
	}

	// The exact address must match.
	if resp := exchangeWithDB(t, db, policyRequest("bad@example.com", "friend@example.com")); resp != "action=REJECT text=bad sender\n\n" {
		t.Fatalf("response = %q, want REJECT bad sender", resp)
	}
}

func TestBlacklistIsCaseInsensitiveOnStoredPattern(t *testing.T) {
	store, db := newFakeDB(t)
	withPolicyCfg(t, "10")
	store.blockSender("%@SPAM.EXAMPLE")

	// Requests are lowercased, so matching must be case-insensitive on both
	// sides just like the SQL lower($1) like lower(sender) comparison.
	if resp := exchangeWithDB(t, db, policyRequest("user@spam.example", "friend@example.com")); resp != "action=REJECT text=bad sender\n\n" {
		t.Fatalf("response = %q, want REJECT bad sender", resp)
	}
}

func TestBlacklistedRecipientTakesEffectWithCleanSender(t *testing.T) {
	store, db := newFakeDB(t)
	withPolicyCfg(t, "10")
	store.blockSender("%@spam.example")
	store.blockRecipient("abuse@example.com")

	if resp := exchangeWithDB(t, db, policyRequest("ok@example.com", "abuse@example.com")); resp != "action=REJECT text=bad recipient\n\n" {
		t.Fatalf("response = %q, want REJECT bad recipient", resp)
	}
	if resp := exchangeWithDB(t, db, policyRequest("ok@example.com", "normal@example.com")); resp != "action=DUNNO\n\n" {
		t.Fatalf("response = %q, want action=DUNNO", resp)
	}
}
