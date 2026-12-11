import { createRoot } from 'react-dom/client';
import { App } from './app/App';
import './console.css';

const root = document.getElementById('root');
if (!root) throw new Error('Console root is missing');

createRoot(root).render(<App />);
