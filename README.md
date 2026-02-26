# Chatbot Application

This workspace started as a simple command‑line Kafka chat and has been extended into a web-based two-person chat app.

## Features

* Command-line client (`cli_chat.py`) for quick testing.
* Flask web server (`web_app.py`) with Socket.IO frontend.
* Kafka backend retains existing message transport.
* SQLite database stores chat history for each topic, shown when users join.
* User login, partner selection and per-pair topic naming.

## Getting started

1. Install dependencies:
   ```powershell
   python -m pip install -r requirements.txt
   ```
2. Make sure a Kafka broker is running on `localhost:9092`.
3. Run the web server:
   ```powershell
   python web_app.py
   ```
4. Visit `http://localhost:5000` in a browser. Log in with a username and start chatting by entering another user’s name.

## Architecture notes

* Each conversation is a Kafka topic named `chat_userA_userB` (sorted lexically).
* The Flask process creates a consumer thread for each active topic, stores incoming messages to SQLite, and emits them to the appropriate Socket.IO room.
* You can still run the CLI client as before by executing `python cli_chat.py`.

## Chat history

Messages are recorded in a local SQLite file (`chat.db` in the application directory). When a user joins a conversation, past messages for that topic are loaded from the database and displayed. History is shared between the web UI and CLI participants because storage happens in the consumer thread.

## Presentation styling

For director‑level demos the UI now uses a background photo (`nyc.jpeg`) and semi‑transparent cards that float above it. **Place your `nyc.jpeg` file in the `static/` folder** so the CSS can load it. You can swap any image you like; the page will automatically cover and darken it for readability.

## Next steps and enhancements

* Add persistent user accounts (Flask-Login/SQLAlchemy) and hashing of passwords.
* Use HTTPS and configure Kafka with SSL/TLS to secure transport.
* Enforce authorization so only invited users can join a topic.
* Add message encryption (end-to-end) if stronger privacy is needed.
* Improve front-end with React/Vue or mobile support.

Feel free to explore and extend!
