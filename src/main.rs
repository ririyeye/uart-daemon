fn main() {
    if let Err(err) = uart_daemon::serve() {
        eprintln!("uart-daemon: {err:#}");
        std::process::exit(1);
    }
}
