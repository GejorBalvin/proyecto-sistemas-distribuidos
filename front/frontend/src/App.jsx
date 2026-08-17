import { useState, useEffect } from 'react';
import io from 'socket.io-client';

// --- FONTAWESOME IMPORTS ---
import { FontAwesomeIcon } from '@fortawesome/react-fontawesome';
import { 
  faSnowflake, 
  faThermometerHalf, 
  faSun 
} from '@fortawesome/free-solid-svg-icons';

// Connect to our backend WebSocket
const socket = io(`http://${import.meta.env.VITE_WS_ADD}`);

function App() {
  const [messages, setMessages] = useState([]);
  const [chargingPoints, setChargingPoints] = useState([]); 
  const [lastUpdated, setLastUpdated] = useState(null);

  // --- LOGIC: Temperature Config ---
  const getTempConfig = (temp) => {
    // Thresholds: Below 0 (Freezing), 0-35 (Normal), Above 35 (Overheating)
    if (temp < 0) return { 
      color: "bg-cyan-100 text-cyan-800 border-cyan-200 hover:bg-cyan-200", 
      icon: faSnowflake,  // <--- Using imported icon object
      label: "Freezing" 
    };
    if (temp >= 20) return { 
      color: "bg-orange-100 text-orange-800 border-orange-200 hover:bg-orange-200", 
      icon: faSun, 
      label: "Overheating" 
    };
    return { 
      color: "bg-blue-50 text-blue-600 border-blue-100 hover:bg-blue-100", 
      icon: faThermometerHalf, 
      label: "Normal" 
    };
  };

  // --- LOGIC: Card Visuals (Impactful Colors) ---
  const getStatusStyles = (status) => {
    if (status === 'ACTIVADO' || status === 'SUMINISTRANDO') {
      return "border-green-400 bg-green-50 shadow-[0_0_15px_rgba(74,222,128,0.2)]";
    }
    if (status === 'DESCONECTADO') {
      return "border-gray-300 bg-gray-50"; 
    }
    return "border-red-400 bg-red-50 shadow-[0_0_15px_rgba(248,113,113,0.2)]"; 
  };

  // WebSocket Connection
  useEffect(() => {
    socket.on('kafka-message', (data) => {
      const newMsg = { ...data, uid: Date.now() };
      setMessages((prev) => [newMsg, ...prev]);
    });
    return () => socket.off('kafka-message');
  }, []);

  // Fetch Function
  const fetchStatus = async () => {
    try {
      const response = await fetch(`http://${import.meta.env.VITE_API_ADD}/cp/status`);
      if (!response.ok) throw new Error('Network error');
      const data = await response.json();
      const pointsArray = Array.isArray(data) ? data : (data.items || []);
      setChargingPoints(pointsArray);
      setLastUpdated(new Date().toLocaleTimeString());
    } catch (error) {
      console.error("Failed to fetch status:", error);
    }
  };

  // Polling
  useEffect(() => {
    fetchStatus();
    const intervalId = setInterval(fetchStatus, 2000);
    return () => clearInterval(intervalId);
  }, []);

  return (
    <div className="min-h-screen bg-gray-100 p-8 font-sans text-gray-800">
      
      {/* CSS for Animations */}
      <style>{`
        @keyframes slideInFade {
          0% { opacity: 0; transform: translateY(-20px); }
          100% { opacity: 1; transform: translateY(0); }
        }
        .animate-log-entry {
          animation: slideInFade 0.4s ease-out forwards;
        }
      `}</style>

      <div className="max-w-screen mx-auto space-y-8" style={{ minHeight: "90vh" }}>
        
        {/* Header */}
        <header className="flex justify-between items-end border-b-2 border-gray-200 pb-4">
          <div>
            <h1 className="text-4xl font-bold text-blue-600 mb-1">EVCharging</h1>
            <p className="text-gray-600">Real-time charging points management</p>
          </div>
          <div className="text-right text-sm text-gray-500">
            {lastUpdated && <p>Last updated: {lastUpdated}</p>}
          </div>
        </header>

        <div className="grid gap-8" style={{ gridTemplateColumns: "3fr 1fr", height: "75vh" }}>

          {/* LEFT PANEL: CARDS */}
          <div className="bg-white p-6 rounded-xl shadow-md border border-gray-200 overflow-y-auto">
            <h2 className="text-xl font-semibold mb-6 flex items-center gap-2">
              <span className="text-gray-700">Live Status</span>
              <span className="px-2 py-1 text-xs bg-blue-100 text-blue-800 rounded-full">
                {chargingPoints.length} Points
              </span>
            </h2>

            <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-2 xl:grid-cols-3 gap-5">
              {chargingPoints.map((point, index) => {
                const tempConfig = getTempConfig(point.temp || 25); 
                const isCharging = point.status === 'SUMINISTRANDO' || (point.currentSession && point.currentSession.active);
                
                return (
                  <div
                    key={point.id || index}
                    className={`p-5 rounded-xl border-2 transition-all duration-300 flex flex-col justify-between relative
                      ${getStatusStyles(point.status)}`}
                  >
                    <div>
                      {/* Header: ID + Status Badge */}
                      <div className="flex justify-between items-start mb-4">
                        <h3 className="font-bold text-xl text-gray-800">
                          {point.id || `CP #${index + 1}`}
                        </h3>
                        <span className={`px-2 py-1 rounded text-xs font-bold uppercase tracking-wide bg-white/50 border border-black/10`}>
                          {point.status || 'UNKNOWN'}
                        </span>
                      </div>

                      {/* Info Grid */}
                      <div className="text-sm text-gray-700 space-y-2 mb-4">
                        <div className="flex justify-between">
                          <span>Location:</span>
                          <span className="font-medium">{point.location}</span>
                        </div>
                        <div className="flex justify-between">
                        </div>
                        <div className="flex justify-between">
                          <span>Price:</span>
                          <span className="font-medium">{point.price?.toFixed(2) || '0.00'} €</span>
                        </div>
                      </div>

                      {/* Temperature Badge with FontAwesome */}
                      <div 
                        className={`flex items-center gap-2 px-3 py-1.5 rounded-lg border w-fit cursor-help transition-colors ${tempConfig.color}`}
                        title={`Temperature: ${point.temp}°C (${tempConfig.label})`}
                        style={{ cursor: 'default' }}
                      >
                        {/* RENDER THE ICON HERE */}
                        <FontAwesomeIcon icon={tempConfig.icon} />
                        <span className="font-bold text-sm">{point.temp || 25}°C</span>
                      </div>
                    </div>

                    {/* Active Session Panel */}
                    {isCharging && (
                      <div className="mt-4 pt-4 border-t border-black/10 animate-pulse">
                        <p className="text-xs font-bold uppercase text-gray-500 mb-2">Active Session</p>
                        <div className="bg-white/60 p-3 rounded-lg space-y-1 text-sm">
                          <div className="flex justify-between">
                            <span>Client:</span>
                            <span className="font-mono font-bold">{point.driver_id || "User_882"}</span>
                          </div>
                          <div className="flex justify-between">
                            <span>Power consumed:</span>
                            <span className="font-bold text-green-700">{point.kw?.toFixed(2) || '0.00'} kW</span>
                          </div>
                          <div className="flex justify-between">
                            <span>Balance:</span>
                            <span className="text-green-700 font-bold">
                              {point.euros ? point.euros.toFixed(2) : "12.4"} €
                            </span>
                          </div>
                        </div>
                      </div>
                    )}

                  </div>
                );
              })}
            </div>
          </div>

          {/* RIGHT PANEL: LOGS */}
          <div className="bg-white p-6 rounded-xl shadow-md border border-gray-200 flex flex-col h-full overflow-hidden">
            <div className="flex justify-between items-center mb-4 shrink-0">
              <h2 className="text-xl font-semibold flex items-center gap-2">
                <span className="w-3 h-3 bg-green-500 rounded-full animate-pulse"></span>
                LOGS
              </h2>
              <button onClick={() => setMessages([])} className="text-xs text-gray-400 hover:text-red-500">Clear</button>
            </div>

            <div className="flex-1 overflow-y-auto pr-2 space-y-3 custom-scrollbar">
              {messages.length === 0 ? (
                <p className="text-gray-400 text-sm text-center italic mt-10">Waiting for stream...</p>
              ) : (
                messages.map((msg, index) => (
                  <div 
                    key={msg.uid || index} 
                    className="bg-white p-3 rounded shadow-sm border-l-4 border-blue-500 animate-log-entry"
                  >
                    <p className="text-sm font-bold text-gray-700 break-words">{msg.value}</p>
                    <p className="text-xs text-gray-400 mt-1">
                      {new Date(msg.timestamp || Date.now()).toLocaleTimeString()}
                    </p>
                  </div>
                ))
              )}
            </div>
          </div>

        </div>
      </div>
    </div>
  );
}

export default App;
