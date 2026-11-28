# FleetConnect (frontend)

Fleet dispatch dashboard on a **real street map**: live vehicles, alerts, a vehicles list
(number plate, fuel, load, driver, odometer) and assignments (pick one or more vehicles, set start and destination, load per vehicle).
Works as a website and as a phone layout. No build step.

## Run in VS Code
1. Open this folder, install the **Live Server** extension, right-click `index.html` -> **Open with Live Server**.
   (Use Live Server, not a double-click: the free place-search service rejects requests with no web address.)
2. You need an internet connection (map tiles, place search, road routing).
3. For the phone view, open the Live Server address in Chrome on your phone (same Wi-Fi) or use browser device mode.

## Files
- `index.html` structure | `styles.css` styling (yellow #f7d569, black, white; light/dark)
- `app.js` alerts, detail card, vehicle details, recent activity, profile, theme
- Inside `index.html` (one script block before `app.js`, one after): config (map center and service URLs, change the start city in `CFG`), `mock-stream` (fake vehicles/alerts so it works without a backend), `live-stream` (template for your backend), alert center, analytics, live map and fuel stations, vehicles + assignments.

## How assignments work
On a card, press a number plate to view that vehicle. In the details panel, use the vehicle buttons at the top to
switch between vehicles on the same assignment. With more than 2 vehicles, the panel arrows open the previous / next vehicle. On cards, arrows slide the row when it doesn't fit.
On Overview, Active = vehicles on an assignment (even if briefly stopped); Idle = all others.

To create one: Assignments tab -> **+ New assignment** -> tick one or more available vehicles -> search a start and destination
(or press **Map** and tap the map) -> enter load (checked against the vehicle capacity) -> Create.
The road route is fetched, drawn on the map, and the (mock) vehicle drives it, with fuel, load, progress and alerts updating.

## Alert Center
Cards, alert queue, **Acknowledge** and **Resolve** update live (`alert-center.js`). An alert also becomes Resolved when its
problem ends. Avg response = time from the alert to your first action. History lasts until the page is reloaded.
With a backend: provide ack and resolve endpoints, and keep an alert's `ts` as the time the problem started
(a resolved alert is reopened only if it clears first or arrives with a new `ts`).
Click a vehicle name, or press **View on map**, to open the selected vehicle on the map.

## Analytics
Live data collected since the page was opened (`analytics.js`); reloading clears it.
Utilization = vehicles on an assignment / all vehicles. Deliveries = completed trips, counted per vehicle.
Alert rate = readings from assigned vehicles that had an active alert. Activity = peak assigned vehicles in each hour.
Zones come from the destination: within 3 km of `CFG.center` is Central, otherwise North/South/East/West.

Analytics also shows idle minutes, alerts raised, assignments done and average fuel.

## Add your backend (Condense pipeline)
A browser cannot read Kafka topics directly: put a thin backend in front that streams your topics (WebSocket/SSE).
1. Fill in the `Live` object in `index.html` (stream URL and the `assign`, `addVehicle`, `ack` and `resolve` endpoints).
   `addVehicle` must reply with the new vehicle as JSON in the telemetry format.
2. In `app.js` set `const Stream=Live;`.
3. Message formats are at the top of the mock stream block in `index.html`.
Notes: the public map, fuel-station (Overpass), Nominatim and OSRM services are for light/demo use; use your own for production.
In the mock, a vehicle starts at the assignment's start point; a real backend would drive it there first.
The profile is saved in the browser only (`store()` in `app.js`); Sign out is a placeholder.

## Pages (left menu)
Overview (stat cards + live map) | Live Tracking (map + alerts) | Vehicles (search by name/plate/driver; **More** on a card opens Vehicle details) |
Assignments (create and track; finished ones leave the list) | Alert Center | Analytics (idle minutes, alerts by type, average fuel) | Settings (profile, alert types).
Vehicle details shows vehicle overview, driver, assigned route & delivery, fuel & telemetry and recent alerts & activity for one vehicle, updating live.
Overview ends with **Recent activity**: the 4 newest events, **See more** shows the rest and **See less** collapses it again.
The bell and avatar in the top bar open Alert Center and Settings. On phones the menu becomes a scrollable strip under the top.

The demo starts with 15 vehicles and 2 running assignments (2 vehicles each). Add more vehicles on the Vehicles page.

## Backend integration (done)
`live.js` replaces the old `Live` template and `app.js` picks it by default (`?demo` gives the mock). See the root README.
