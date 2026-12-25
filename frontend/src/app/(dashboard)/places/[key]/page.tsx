import React from 'react';
import PlaceView from '@/components/places/PlaceView';

export default async function PlacePage({ params }: { params: Promise<{ key: string }> }) {
  const { key } = await params;
  return <PlaceView placeKey={encodeURIComponent(decodeURIComponent(key))} />;
}
