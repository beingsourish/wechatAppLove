import sqlite3
from datetime import datetime

from flask import Flask, render_template, request, redirect, url_for, session
import os
from flask_socketio import SocketIO, join_room, leave_room, emit
from kafka import KafkaProducer, KafkaConsumer
import threading

# location of sqlite database file
DATABASE = 'chat.db'

app = Flask(__name__)
app.secret_key = "replace_with_a_real_secret"
socketio = SocketIO(app)

# Kafka producer - shared
producer = KafkaProducer(bootstrap_servers='localhost:9092')

# track running consumer threads by topic
_consumer_threads = {}


def init_db():
    conn = sqlite3.connect(DATABASE)
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            topic TEXT NOT NULL,
            sender TEXT,
            body TEXT,
            ts TEXT NOT NULL
        )
    ''')
    conn.commit()
    conn.close()


def save_message(topic, raw_text):
    # raw_text expected as "sender: body" or just text
    parts = raw_text.split(': ', 1)
    sender = parts[0] if len(parts) > 1 else ''
    body = parts[1] if len(parts) > 1 else raw_text
    ts = datetime.utcnow().isoformat()
    conn = sqlite3.connect(DATABASE)
    c = conn.cursor()
    c.execute(
        'INSERT INTO messages(topic, sender, body, ts) VALUES(?,?,?,?)',
        (topic, sender, body, ts)
    )
    conn.commit()
    conn.close()


def fetch_history(topic):
    conn = sqlite3.connect(DATABASE)
    c = conn.cursor()
    c.execute('SELECT sender, body, ts FROM messages WHERE topic = ? ORDER BY id', (topic,))
    rows = c.fetchall()
    conn.close()
    return rows


def _start_consumer(topic):
    if topic in _consumer_threads:
        return

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers='localhost:9092',
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id=None,
        # no timeout; keep the consumer running until program exit
    )

    def run():
        try:
            for message in consumer:
                text = message.value.decode()
                # persist message so history is available
                try:
                    save_message(topic, text)
                except Exception:
                    pass
                # send to all web clients in the room matching the topic
                print(f"[emit] topic={topic} text={text}")
                socketio.emit('message', {'text': text}, room=topic)
        except Exception as e:
            print(f"consumer for {topic} terminating: {e}")
        finally:
            consumer.close()
            print(f"consumer thread for {topic} finished")

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    _consumer_threads[topic] = thread


@app.route('/', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        username = request.form.get('username')
        if username:
            session['username'] = username
            return redirect(url_for('index'))
    return render_template('login.html')


@app.route('/logout')
def logout():
    session.pop('username', None)
    return redirect(url_for('login'))


@app.route('/index')
def index():
    if 'username' not in session:
        return redirect(url_for('login'))
    return render_template('index.html', username=session['username'])


@app.route('/chat')
def chat():
    if 'username' not in session:
        return redirect(url_for('login'))
    partner = request.args.get('partner')
    if not partner:
        return redirect(url_for('index'))
    # compute canonical topic name for the pair
    users = sorted([session['username'], partner])
    topic = f"chat_{users[0]}_{users[1]}"
    return render_template('chat.html', topic=topic, username=session['username'], partner=partner)


@socketio.on('join')
def on_join(data):
    topic = data.get('topic')
    print(f"[join] user={session.get('username')} topic={topic}")
    if not topic:
        return
    join_room(topic)
    _start_consumer(topic)
    # send chat history to just this client
    history = fetch_history(topic)
    for sender, body, ts in history:
        text = f"{sender}: {body}" if sender else body
        emit('message', {'text': text})


@socketio.on('leave')
def on_leave(data):
    topic = data.get('topic')
    print(f"[leave] user={session.get('username')} topic={topic}")
    if topic:
        leave_room(topic)


@socketio.on('message')
def handle_message(data):
    topic = data.get('topic')
    text = data.get('text')
    print(f"[msg] user={session.get('username')} topic={topic} text={text}")
    if topic and text:
        try:
            producer.send(topic, text.encode())
            producer.flush()
        except Exception as e:
            print(f"producer error: {e}")


if __name__ == '__main__':
    print(f"Starting server PID={os.getpid()}")
    init_db()
    # disable the Flask auto-reloader to avoid duplicate consumer threads
    socketio.run(app, host='0.0.0.0', port=5000, debug=True, use_reloader=False)
