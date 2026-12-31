"""Check the reader's error after the replay loop in recoverGeneric."""
import pathlib

path = pathlib.Path("pkg/ingester/recovery.go")
source = path.read_text()
before = """				errCh <- err
				continue
			}
		}

		for _, w := range inputs {
"""
after = """				errCh <- err
				continue
			}
		}
		// Next also returns false when it hits a damaged record.
		if err := reader.Err(); err != nil {
			errCh <- err
		}

		for _, w := range inputs {
"""
assert source.count(before) == 1
path.write_text(source.replace(before, after))
