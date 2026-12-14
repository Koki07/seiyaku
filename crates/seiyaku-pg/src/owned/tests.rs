use super::*;

fn binaries() -> PathBuf {
    std::env::var_os("SEIYAKU_PG_BIN_DIR")
        .map(PathBuf::from)
        .expect("set SEIYAKU_PG_BIN_DIR to the local PostgreSQL bin directory")
}

fn assert_guard_error<T>(result: Result<T, GuardError>, expected: Guard) {
    assert!(
        matches!(result, Err(GuardError::Unverified(actual)) if actual == expected),
        "expected failure of {expected:?}"
    );
}

// No PostgreSQL StartupMessage has been sent on the stream, so the server has
// nothing to send. EOF would indicate that disconnect actually ran.
fn assert_connected(connection: &mut OwnedConnection) {
    connection
        .stream
        .set_read_timeout(Some(Duration::from_millis(25)))
        .unwrap();
    assert!(matches!(
        connection.read(&mut [0_u8; 1]),
        Err(error)
            if matches!(error.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock)
    ));
}

fn assert_refuses_both(
    harness: &mut PgOwnedHarness,
    connection: &mut OwnedConnection,
    guard: Guard,
) {
    assert_guard_error(harness.kill(), guard);
    assert_guard_error(harness.disconnect(connection), guard);
    assert_connected(connection);
}

#[test]
#[ignore = "requires an unprivileged local PostgreSQL installation"]
fn each_missing_ownership_fact_blocks_both_faults() {
    let mut harness = PgOwnedHarness::start(binaries()).unwrap();
    let mut connection = harness.connect().unwrap();
    let nonce_path = harness.data.join("seiyaku-owner");

    fs::remove_file(&nonce_path).unwrap();
    assert_refuses_both(&mut harness, &mut connection, Guard::Nonce);
    fs::write(&nonce_path, &harness.nonce).unwrap();

    let original = std::mem::replace(&mut harness.nonce, random_hex().unwrap());
    fs::write(&nonce_path, &harness.nonce).unwrap();
    connection.owner_nonce.clone_from(&harness.nonce);
    assert_refuses_both(&mut harness, &mut connection, Guard::Nonce);
    harness.nonce = original;
    connection.owner_nonce.clone_from(&harness.nonce);
    fs::write(&nonce_path, &harness.nonce).unwrap();

    let original = harness.system_identifier;
    harness.system_identifier ^= 1;
    assert_refuses_both(&mut harness, &mut connection, Guard::SystemIdentifier);
    harness.system_identifier = original;

    let original = harness.endpoint;
    harness.endpoint.set_port(0);
    assert_refuses_both(&mut harness, &mut connection, Guard::Endpoint);
    harness.endpoint = original;
    harness.endpoint.set_ip(Ipv4Addr::UNSPECIFIED);
    assert_refuses_both(&mut harness, &mut connection, Guard::Endpoint);
    harness.endpoint = original;

    // Hold the actual PostgreSQL Child alive outside the harness. A different
    // genuine Child cannot be used as evidence for the healthy server.
    let substitute = Command::new("sleep").arg("30").spawn().unwrap();
    let original = std::mem::replace(&mut harness.child, substitute);
    let kill = harness.kill();
    let disconnect = harness.disconnect(&connection);
    let mut substitute = std::mem::replace(&mut harness.child, original);
    if substitute.try_wait().unwrap().is_none() {
        substitute.kill().unwrap();
        substitute.wait().unwrap();
    }
    assert_guard_error(kill, Guard::Child);
    assert_guard_error(disconnect, Guard::Child);
    assert_connected(&mut connection);

    harness.verify_ownership().unwrap();
    assert!(harness.child.try_wait().unwrap().is_none());
    harness.disconnect(&connection).unwrap();
    assert_eq!(connection.read(&mut [0_u8; 1]).unwrap(), 0);
    assert!(harness.child.try_wait().unwrap().is_none());
    harness.kill().unwrap();
    assert!(harness.child.try_wait().unwrap().is_some());
}

#[test]
#[ignore = "requires an unprivileged local PostgreSQL installation"]
fn a_foreign_connection_is_never_disconnected() {
    let mut first = PgOwnedHarness::start(binaries()).unwrap();
    let mut second = PgOwnedHarness::start(binaries()).unwrap();
    let mut connection = second.connect().unwrap();

    assert_guard_error(first.disconnect(&connection), Guard::ConnectionOwner);
    assert_connected(&mut connection);

    // Even a socket claiming the expected nonce must match the peer endpoint.
    connection.owner_nonce.clone_from(&first.nonce);
    assert_guard_error(first.disconnect(&connection), Guard::Endpoint);
    assert_connected(&mut connection);
}

#[test]
#[ignore = "requires an unprivileged local PostgreSQL installation"]
fn crash_recovery_checks_ownership_and_restarts_the_same_cluster() {
    let mut harness = PgOwnedHarness::start(binaries()).unwrap();
    let original_pid = harness.child.id();
    let system_identifier = harness.system_identifier;
    let endpoint = harness.endpoint();
    let nonce_path = harness.data.join("seiyaku-owner");

    fs::write(&nonce_path, "unrelated nonce").unwrap();
    assert_guard_error(harness.crash_and_restart(), Guard::Nonce);
    assert!(harness.child.try_wait().unwrap().is_none());
    assert_eq!(harness.child.id(), original_pid);

    fs::write(&nonce_path, &harness.nonce).unwrap();
    let recovery = harness.crash_and_restart().unwrap();
    assert_eq!(recovery.stopped_pid, original_pid);
    assert_ne!(recovery.restarted_pid, original_pid);
    assert_eq!(recovery.restarted_pid, harness.child.id());
    assert_eq!(recovery.system_identifier, system_identifier);
    assert_eq!(harness.endpoint(), endpoint);
    harness.verify_ownership().unwrap();
}
