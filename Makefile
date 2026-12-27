.PHONY: test smoke quickstart
test:
	python3 -m unittest discover -s tests -v
	node ui/test_ui.js
smoke: test quickstart
quickstart:
	python3 quickstart.py
