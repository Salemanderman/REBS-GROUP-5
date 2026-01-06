"""
Practical Examples of Reactive and Event-Based Systems

This module demonstrates various use cases of the event system:
1. Temperature Monitoring System (Observer Pattern)
2. Chat Application (Event Bus)
3. User Authentication System (EventEmitter)
4. Shopping Cart (Reactive Properties)
"""

from event_system import (
    EventBus, EventEmitter, Event, Observer, Subject, ReactiveProperty
)
from typing import List
from datetime import datetime


# Example 1: Temperature Monitoring System using Observer Pattern
class TemperatureSensor(Subject):
    """A temperature sensor that notifies observers of temperature changes."""
    
    def __init__(self, sensor_id: str):
        super().__init__()
        self.sensor_id = sensor_id
        self._temperature = 20.0  # Default temperature in Celsius
    
    @property
    def temperature(self) -> float:
        return self._temperature
    
    @temperature.setter
    def temperature(self, value: float):
        old_temp = self._temperature
        self._temperature = value
        self.notify("temperature_change", {
            "sensor_id": self.sensor_id,
            "old_temperature": old_temp,
            "new_temperature": value,
            "timestamp": datetime.now()
        })


class TemperatureDisplay(Observer):
    """Displays current temperature."""
    
    def __init__(self, name: str):
        self.name = name
        self.current_temp = None
    
    def update(self, subject: Subject, event_type: str, data: dict) -> None:
        if event_type == "temperature_change":
            self.current_temp = data["new_temperature"]
            print(f"[{self.name}] Temperature updated: {self.current_temp}°C")


class TemperatureAlert(Observer):
    """Alerts when temperature exceeds threshold."""
    
    def __init__(self, threshold: float):
        self.threshold = threshold
        self.alerts_triggered = 0
    
    def update(self, subject: Subject, event_type: str, data: dict) -> None:
        if event_type == "temperature_change":
            temp = data["new_temperature"]
            if temp > self.threshold:
                self.alerts_triggered += 1
                print(f"⚠️  ALERT: Temperature {temp}°C exceeds threshold {self.threshold}°C")


class TemperatureLogger(Observer):
    """Logs all temperature readings."""
    
    def __init__(self):
        self.log: List[dict] = []
    
    def update(self, subject: Subject, event_type: str, data: dict) -> None:
        if event_type == "temperature_change":
            self.log.append(data)
            print(f"[Logger] Recorded temperature: {data['new_temperature']}°C at {data['timestamp']}")


# Example 2: Chat Application using Event Bus
class ChatRoom:
    """A chat room using event bus for message passing."""
    
    def __init__(self, name: str, event_bus: EventBus):
        self.name = name
        self.event_bus = event_bus
        self.messages: List[dict] = []
        
        # Subscribe to relevant events
        self.event_bus.subscribe("user_joined", self._on_user_joined)
        self.event_bus.subscribe("user_left", self._on_user_left)
        self.event_bus.subscribe("message_sent", self._on_message_sent)
    
    def _on_user_joined(self, event: Event):
        if event.data["room"] == self.name:
            print(f"[{self.name}] {event.data['username']} joined the room")
    
    def _on_user_left(self, event: Event):
        if event.data["room"] == self.name:
            print(f"[{self.name}] {event.data['username']} left the room")
    
    def _on_message_sent(self, event: Event):
        if event.data["room"] == self.name:
            self.messages.append(event.data)
            print(f"[{self.name}] {event.data['username']}: {event.data['message']}")


class ChatUser:
    """A chat user that can send messages."""
    
    def __init__(self, username: str, event_bus: EventBus):
        self.username = username
        self.event_bus = event_bus
        self.current_room = None
    
    def join_room(self, room_name: str):
        self.current_room = room_name
        self.event_bus.publish(Event(
            type="user_joined",
            data={"username": self.username, "room": room_name},
            source=self.username
        ))
    
    def leave_room(self):
        if self.current_room:
            self.event_bus.publish(Event(
                type="user_left",
                data={"username": self.username, "room": self.current_room},
                source=self.username
            ))
            self.current_room = None
    
    def send_message(self, message: str):
        if self.current_room:
            self.event_bus.publish(Event(
                type="message_sent",
                data={
                    "username": self.username,
                    "room": self.current_room,
                    "message": message,
                    "timestamp": datetime.now()
                },
                source=self.username
            ))


# Example 3: User Authentication System using EventEmitter
class AuthenticationService(EventEmitter):
    """Authentication service that emits events for auth actions."""
    
    def __init__(self):
        super().__init__()
        self.users = {}
        self.logged_in_users = set()
    
    def register(self, username: str, password: str) -> bool:
        if username in self.users:
            self.emit("registration_failed", {
                "username": username,
                "reason": "User already exists"
            })
            return False
        
        self.users[username] = password
        self.emit("user_registered", {
            "username": username,
            "timestamp": datetime.now()
        })
        return True
    
    def login(self, username: str, password: str) -> bool:
        if username not in self.users:
            self.emit("login_failed", {
                "username": username,
                "reason": "User not found"
            })
            return False
        
        if self.users[username] != password:
            self.emit("login_failed", {
                "username": username,
                "reason": "Invalid password"
            })
            return False
        
        self.logged_in_users.add(username)
        self.emit("user_logged_in", {
            "username": username,
            "timestamp": datetime.now()
        })
        return True
    
    def logout(self, username: str):
        if username in self.logged_in_users:
            self.logged_in_users.remove(username)
            self.emit("user_logged_out", {
                "username": username,
                "timestamp": datetime.now()
            })


# Example 4: Shopping Cart using Reactive Properties
class ShoppingCart:
    """A shopping cart demonstrating reactive programming."""
    
    def __init__(self):
        self.items = ReactiveProperty([])
        self.total = ReactiveProperty(0.0)
        
        # React to item changes by updating total
        self.items.subscribe(self._update_total)
    
    def _update_total(self, old_items, new_items):
        """Automatically update total when items change."""
        new_total = sum(item["price"] * item["quantity"] for item in new_items)
        self.total.value = new_total
    
    def add_item(self, name: str, price: float, quantity: int = 1):
        """Add an item to the cart."""
        current_items = self.items.value.copy()
        
        # Check if item already exists
        for item in current_items:
            if item["name"] == name:
                item["quantity"] += quantity
                self.items.value = current_items
                return
        
        # Add new item
        current_items.append({
            "name": name,
            "price": price,
            "quantity": quantity
        })
        self.items.value = current_items
    
    def remove_item(self, name: str):
        """Remove an item from the cart."""
        current_items = self.items.value.copy()
        self.items.value = [item for item in current_items if item["name"] != name]
    
    def clear(self):
        """Clear all items from the cart."""
        self.items.value = []


def demo_temperature_monitoring():
    """Demonstrate temperature monitoring system."""
    print("\n" + "="*60)
    print("DEMO 1: Temperature Monitoring System (Observer Pattern)")
    print("="*60)
    
    # Create temperature sensor
    sensor = TemperatureSensor("SENSOR-001")
    
    # Create and attach observers
    display = TemperatureDisplay("Main Display")
    alert = TemperatureAlert(threshold=25.0)
    logger = TemperatureLogger()
    
    sensor.attach(display)
    sensor.attach(alert)
    sensor.attach(logger)
    
    # Simulate temperature changes
    print("\nSimulating temperature changes...")
    sensor.temperature = 22.0
    sensor.temperature = 26.0  # Should trigger alert
    sensor.temperature = 28.5  # Should trigger alert again
    sensor.temperature = 23.0


def demo_chat_application():
    """Demonstrate chat application."""
    print("\n" + "="*60)
    print("DEMO 2: Chat Application (Event Bus)")
    print("="*60)
    
    # Create event bus and chat room
    event_bus = EventBus()
    lobby = ChatRoom("Lobby", event_bus)
    
    # Create users
    alice = ChatUser("Alice", event_bus)
    bob = ChatUser("Bob", event_bus)
    
    # Users join and chat
    print("\nUsers joining chat room...")
    alice.join_room("Lobby")
    bob.join_room("Lobby")
    
    print("\nUsers chatting...")
    alice.send_message("Hello everyone!")
    bob.send_message("Hi Alice!")
    alice.send_message("How are you?")
    
    print("\nUser leaving...")
    alice.leave_room()


def demo_authentication():
    """Demonstrate authentication system."""
    print("\n" + "="*60)
    print("DEMO 3: User Authentication System (EventEmitter)")
    print("="*60)
    
    auth_service = AuthenticationService()
    
    # Set up event listeners
    auth_service.on("user_registered", 
                   lambda data: print(f"✓ New user registered: {data['username']}"))
    auth_service.on("user_logged_in", 
                   lambda data: print(f"✓ User logged in: {data['username']}"))
    auth_service.on("user_logged_out", 
                   lambda data: print(f"✓ User logged out: {data['username']}"))
    auth_service.on("login_failed", 
                   lambda data: print(f"✗ Login failed for {data['username']}: {data['reason']}"))
    
    # Simulate authentication flow
    print("\nUser registration and authentication...")
    auth_service.register("john_doe", "password123")
    auth_service.login("john_doe", "wrong_password")
    auth_service.login("john_doe", "password123")
    auth_service.logout("john_doe")


def demo_shopping_cart():
    """Demonstrate shopping cart with reactive properties."""
    print("\n" + "="*60)
    print("DEMO 4: Shopping Cart (Reactive Properties)")
    print("="*60)
    
    cart = ShoppingCart()
    
    # Subscribe to changes
    cart.items.subscribe(
        lambda old, new: print(f"Cart items changed: {len(new)} item(s)")
    )
    cart.total.subscribe(
        lambda old, new: print(f"Total updated: ${old:.2f} → ${new:.2f}")
    )
    
    # Simulate shopping
    print("\nAdding items to cart...")
    cart.add_item("Laptop", 999.99)
    cart.add_item("Mouse", 29.99)
    cart.add_item("Keyboard", 79.99)
    
    print("\nAdding more of existing item...")
    cart.add_item("Mouse", 29.99)  # Add another mouse
    
    print("\nRemoving item...")
    cart.remove_item("Keyboard")
    
    print(f"\nFinal cart total: ${cart.total.value:.2f}")


if __name__ == "__main__":
    """Run all demonstrations."""
    demo_temperature_monitoring()
    demo_chat_application()
    demo_authentication()
    demo_shopping_cart()
    
    print("\n" + "="*60)
    print("All demos completed!")
    print("="*60)
