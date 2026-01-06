# Reactive and Event-Based Systems - Assignment 2

This repository contains a comprehensive implementation of reactive and event-based system patterns in Python, demonstrating core concepts including:

- **Event Bus Pattern**: Centralized publish-subscribe messaging
- **Observer Pattern**: Subject-observer relationships for state change notifications
- **Event Emitter Pattern**: Decentralized event emission and handling
- **Reactive Properties**: Automatic propagation of value changes

## 📁 Project Structure

```
REBS-GROUP-5/
├── event_system.py          # Core event system implementation
├── examples.py              # Practical examples and demonstrations
├── test_event_system.py     # Comprehensive unit tests
└── README.md                # Documentation
```

## 🚀 Quick Start

### Prerequisites

- Python 3.7 or higher

### Running the Examples

Execute the examples to see the event system in action:

```bash
python examples.py
```

This will run four demonstrations:
1. **Temperature Monitoring System** - Observer pattern implementation
2. **Chat Application** - Event bus for messaging
3. **User Authentication System** - Event emitter for auth events
4. **Shopping Cart** - Reactive properties for automatic updates

### Running Tests

Execute the test suite to verify the implementation:

```bash
python -m unittest test_event_system.py -v
```

Or run with pytest (if installed):

```bash
pytest test_event_system.py -v
```

## 📚 Core Components

### 1. Event Class

Encapsulates event data with metadata:

```python
from event_system import Event
from datetime import datetime

event = Event(
    type="user_action",
    data={"action": "click", "button": "submit"},
    source="ui_component"
)
```

**Attributes:**
- `type`: Event type identifier
- `data`: Event payload
- `timestamp`: Automatic timestamp
- `source`: Optional source identifier

### 2. EventBus

Centralized publish-subscribe pattern for decoupled communication:

```python
from event_system import EventBus, Event

# Create event bus
bus = EventBus()

# Subscribe to events
def handle_event(event):
    print(f"Received: {event.data}")

bus.subscribe("my_event", handle_event)

# Publish events
bus.publish(Event(type="my_event", data="Hello World"))

# Unsubscribe
bus.unsubscribe("my_event", handle_event)
```

**Features:**
- Thread-safe operations
- Event history tracking
- Multiple subscribers per event type
- Selective subscription management

### 3. EventEmitter

Decentralized event emission for component-specific events:

```python
from event_system import EventEmitter

# Create emitter
emitter = EventEmitter()

# Register listener
def on_data(data):
    print(f"Data received: {data}")

emitter.on("data", on_data)

# Emit event
emitter.emit("data", {"value": 42})

# One-time listener
emitter.once("init", lambda data: print("Initialized"))

# Remove listener
emitter.off("data", on_data)
```

**Features:**
- Simple event registration and emission
- One-time listeners with `once()`
- Flexible listener management

### 4. Observer Pattern

Classical observer pattern implementation:

```python
from event_system import Observer, Subject

# Define observer
class MyObserver(Observer):
    def update(self, subject, event_type, data):
        print(f"Notified: {event_type} with {data}")

# Create subject and attach observer
subject = Subject()
observer = MyObserver()
subject.attach(observer)

# Notify observers
subject.notify("state_changed", {"new_state": "active"})

# Detach observer
subject.detach(observer)
```

**Use Cases:**
- State monitoring
- Change propagation
- Loose coupling between components

### 5. ReactiveProperty

Reactive programming with automatic change notifications:

```python
from event_system import ReactiveProperty

# Create reactive property
temperature = ReactiveProperty(20.0)

# Subscribe to changes
def on_temp_change(old_value, new_value):
    print(f"Temperature changed: {old_value}°C → {new_value}°C")

temperature.subscribe(on_temp_change)

# Change value (triggers notification)
temperature.value = 25.0

# Access current value
print(f"Current: {temperature.value}")
```

**Features:**
- Automatic change detection
- Subscriber notifications
- No notification for unchanged values

## 💡 Example Use Cases

### Temperature Monitoring System

Demonstrates the **Observer Pattern** with multiple observers monitoring a temperature sensor:

```python
from examples import demo_temperature_monitoring
demo_temperature_monitoring()
```

**Components:**
- `TemperatureSensor` (Subject): Monitors temperature
- `TemperatureDisplay` (Observer): Displays current temperature
- `TemperatureAlert` (Observer): Triggers alerts on threshold
- `TemperatureLogger` (Observer): Logs all readings

### Chat Application

Demonstrates **Event Bus** for decoupled messaging:

```python
from examples import demo_chat_application
demo_chat_application()
```

**Components:**
- `ChatRoom`: Manages room-specific messages
- `ChatUser`: Sends messages through event bus
- Events: `user_joined`, `user_left`, `message_sent`

### Authentication System

Demonstrates **Event Emitter** for authentication events:

```python
from examples import demo_authentication
demo_authentication()
```

**Events:**
- `user_registered`: User registration completed
- `user_logged_in`: Successful login
- `user_logged_out`: User logout
- `login_failed`: Failed login attempt

### Shopping Cart

Demonstrates **Reactive Properties** with automatic total calculation:

```python
from examples import demo_shopping_cart
demo_shopping_cart()
```

**Features:**
- Items list as reactive property
- Total automatically updates when items change
- Change notifications for both properties

## 🔬 Testing

The test suite covers:

- ✅ Event creation and attributes
- ✅ EventBus subscribe/publish/unsubscribe
- ✅ Event history tracking and filtering
- ✅ EventEmitter on/off/emit/once
- ✅ Observer pattern attach/detach/notify
- ✅ ReactiveProperty value changes and notifications
- ✅ Thread safety for concurrent operations

Run tests with:

```bash
python -m unittest test_event_system.py
```

## 🏗️ Architecture Patterns

### Publish-Subscribe (EventBus)

```
Publisher → EventBus → Subscriber 1
                    → Subscriber 2
                    → Subscriber 3
```

**Benefits:**
- Decoupling of components
- Scalable communication
- Central event management

### Observer Pattern

```
Subject → Observer 1
       → Observer 2
       → Observer 3
```

**Benefits:**
- Direct relationship management
- State change notifications
- One-to-many dependencies

### Reactive Properties

```
Property Value Change → Automatic Notification → Subscribers
```

**Benefits:**
- Automatic updates
- Declarative relationships
- Reduced boilerplate

## 🔐 Thread Safety

All core components are thread-safe:

- **EventBus**: Uses locks for subscriber management and publishing
- **EventEmitter**: Thread-safe listener management
- **Subject**: Protected observer list operations
- **ReactiveProperty**: Synchronized value updates

## 📝 Best Practices

1. **Use EventBus for global events**: System-wide notifications, cross-component communication
2. **Use EventEmitter for component events**: Component-specific events, local state changes
3. **Use Observer for direct relationships**: When subject-observer relationship is explicit
4. **Use ReactiveProperty for derived state**: Automatic calculations, dependent values

## 🎯 Key Concepts Demonstrated

1. **Decoupling**: Components communicate without direct dependencies
2. **Reactive Programming**: Changes automatically propagate to interested parties
3. **Event-Driven Architecture**: System behavior driven by events
4. **Observer Pattern**: Classical design pattern implementation
5. **Thread Safety**: Concurrent access protection
6. **Error Handling**: Graceful handling of subscriber exceptions

## 📖 Further Reading

- [Observer Pattern](https://refactoring.guru/design-patterns/observer)
- [Publish-Subscribe Pattern](https://en.wikipedia.org/wiki/Publish%E2%80%93subscribe_pattern)
- [Reactive Programming](https://en.wikipedia.org/wiki/Reactive_programming)
- [Event-Driven Architecture](https://en.wikipedia.org/wiki/Event-driven_architecture)

## 👥 Authors

Group 5 - Reactive and Event-Based Systems Course

## 📄 License

This project is created for educational purposes as part of a university assignment.