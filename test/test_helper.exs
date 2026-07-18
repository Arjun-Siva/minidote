ExUnit.start()

# Ensure clean test directory on launch
File.rm_rf!("data")
File.mkdir_p!("data")

ExUnit.start(capture_log: true)
