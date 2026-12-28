# VHS tape to record a terminal demo GIF for README.md
# Install VHS: brew install vhs
# Run:         cargo build --release && mkdir -p docs && vhs demo.tape

Output docs/demo.gif
Set Shell "zsh"
Set FontSize 14
Set Width 1200
Set Height 720
Set Padding 16
Set TypingSpeed 40ms

Hide
Type "alias dataslice='./target/release/dataslice'"
Enter
Type "dataslice gen --out /tmp/ds_demo --rows 50000"
Enter
Sleep 1s
Type "clear"
Enter
Show

Type "dataslice profile /tmp/ds_demo/trades_v1.parquet --date-col as_of_date"
Enter
Sleep 3.5s

Type "dataslice diff /tmp/ds_demo/trades_v1.parquet /tmp/ds_demo/trades_v2.parquet --key trade_id --date-col as_of_date"
Enter
Sleep 4s

Type "dataslice join-check /tmp/ds_demo/trades_v1.parquet /tmp/ds_demo/counterparties.parquet --on counterparty_id"
Enter
Sleep 3s

Type "dataslice corr /tmp/ds_demo/trades_v1.parquet"
Enter
Sleep 3s

Hide
Type "rm -rf /tmp/ds_demo"
Enter
