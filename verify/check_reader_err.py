"""Check the reader's error after the replay loop in recoverGeneric instead of inside it."""
import pathlib

path = pathlib.Path("pkg/ingester/recovery.go")
source = path.read_text()
for before, after in [
    ("""			b := reader.Record()
			if err := reader.Err(); err != nil {
				errCh <- err
				continue
			}

""", """			b := reader.Record()
"""),
    ("""				continue
			}
		}

		for _, w := range inputs {
""", """				continue
			}
		}
		// Next also returns false when it hits a damaged record.
		if err := reader.Err(); err != nil {
			errCh <- err
		}

		for _, w := range inputs {
"""),
]:
    assert source.count(before) == 1, before
    source = source.replace(before, after)
path.write_text(source)
