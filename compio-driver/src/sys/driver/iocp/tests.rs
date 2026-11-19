use std::{io::ErrorKind, num::NonZero, time::Duration};

use crate::Proactor;

fn queue_notifications(proactor: &Proactor, count: usize) {
    let notify = &proactor.driver.notify;
    for _ in 0..count {
        notify.port.post_raw(&notify.overlapped).unwrap();
    }
}

fn queued_notifications(proactor: &Proactor) -> usize {
    match proactor.driver.port().poll(Some(Duration::ZERO)) {
        Ok(entries) => entries.count(),
        Err(error) if error.kind() == ErrorKind::TimedOut => 0,
        Err(error) => panic!("could not drain test port: {error}"),
    }
}

#[test]
fn nonblocking_batch_limit() {
    let mut proactor = Proactor::builder()
        .iocp_nonblocking_batch_limit(NonZero::new(16).unwrap())
        .build()
        .unwrap();

    queue_notifications(&proactor, 33);
    proactor.poll(Some(Duration::ZERO)).unwrap();
    proactor.poll(Some(Duration::ZERO)).unwrap();
    assert_eq!(queued_notifications(&proactor), 1);

    queue_notifications(&proactor, 33);
    proactor.poll(Some(Duration::from_millis(1))).unwrap();
    assert_eq!(queued_notifications(&proactor), 0);

    queue_notifications(&proactor, 33);
    proactor.driver.drain_for_drop(Duration::ZERO).unwrap();
    assert_eq!(queued_notifications(&proactor), 0);
}

#[test]
fn blocking_batch_limit() {
    let mut proactor = Proactor::builder()
        .iocp_blocking_batch_limit(NonZero::new(16).unwrap())
        .build()
        .unwrap();

    queue_notifications(&proactor, 33);
    proactor.poll(Some(Duration::from_millis(1))).unwrap();
    proactor.poll(Some(Duration::from_millis(1))).unwrap();
    assert_eq!(queued_notifications(&proactor), 1);

    queue_notifications(&proactor, 33);
    proactor.poll(Some(Duration::ZERO)).unwrap();
    assert_eq!(queued_notifications(&proactor), 0);
}

#[test]
fn default_batch_sizes() {
    let mut proactor = Proactor::builder().build().unwrap();
    queue_notifications(&proactor, 1025);
    proactor.poll(Some(Duration::ZERO)).unwrap();
    assert_eq!(queued_notifications(&proactor), 1);

    queue_notifications(&proactor, 1025);
    proactor.poll(Some(Duration::from_millis(1))).unwrap();
    assert_eq!(queued_notifications(&proactor), 1);
}
