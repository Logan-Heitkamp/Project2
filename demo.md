# Demo Commands

Commands to use during the demo. Starts assuming clients and server files have just been run using:

```
make server
```
and
```
make client
```

---

## Part 1: Public Board

### 1. Join all clients to public board

Client 1, 2, 3:
```
%join client
```

### 2. Send message from Client 1

```
%post "Hello World" Hello, this is Client1 on Public board
```

---

## Part 2: Groups

### 1. Join school from Client 1

```
%groupjoin school
```

### 2. Join sports from Client 2

```
%groupjoin sports
```

### 3. Join sports from Client 3

```
%groupjoin sports
```

### 4. Post message to school from Client 1

```
%grouppost school "Hello School" Hello, this is Client1 on School board
```

### 5. Post message to sports from Client 2

```
%grouppost sports "Hello Sports" Hello, this is Client2 on Sports board
```

### 6. Join music from Client 2

```
%groupjoin music
```

### 7. Post messages to group(s) from Client 2

School (expected to fail, Client 2 is not in school):
```
%grouppost school "Announcement" Warning! Homework due today
```

Sports:
```
%grouppost sports "Gameday" Get your tickets now for today's game
```

Music:
```
%grouppost music "New Album" Listen to my new album out now
```

### 8. Leave groups (Client 1)

School:
```
%groupleave school
```

Public:
```
%leave
```

### 9. Leave groups (Client 2)

Music:
```
%groupleave music
```

Sports:
```
%groupleave sports
```

School:
```
%groupleave school
```

Public:
```
%leave
```

### 10. Leave groups (Client 3)

Sports:
```
%groupleave sports
```

School:
```
%groupleave school
```

Public:
```
%leave
```

### 11. Disconnect from server

Each client (leaving a group is not the same as disconnecting):
```
%exit
```
